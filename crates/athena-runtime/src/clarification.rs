//! Durable clarification control flow. Answers are data, never permissions.
use crate::store::EventStore;
use athena_contract::{AthenaError, ClarificationAnswer, ClarificationContinuationStatus as C,
    ClarificationDisposition as D, ClarificationQuestion, ClarificationResolution, ClarificationStatus as S};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

pub(crate) const TOOL: &str = "request_clarification";
pub(crate) struct ClarificationTool;
#[async_trait::async_trait]
impl athena_contract::Tool for ClarificationTool {
    fn schema(&self)->athena_contract::ToolSchema {
        athena_contract::ToolSchema {name:TOOL.into(),description:"Ask the user for missing information and pause dependent operations. An answer is never permission to execute a tool.".into(),
            input_schema:serde_json::json!({"type":"object","properties":{"prompt":{"type":"string"},"choices":{"type":"array","items":{"type":"object","properties":{"id":{"type":"string"},"label":{"type":"string"}},"required":["id","label"],"additionalProperties":false}},"allow_free_text":{"type":"boolean"},"blocked_operation":{"type":"string"}},"required":["prompt"],"additionalProperties":false}),read_only:true,defer_loading:false}
    }
    async fn execute(&self,_:Value,_:&athena_contract::ToolExecutionContext)->Result<athena_contract::ToolOutput,AthenaError>{Err(AthenaError::Config("clarification is a runtime control operation".into()))}
}
pub(crate) fn question(sid:&str,turn:&str,call:&str,args:&Value,blocked:Vec<String>)->Result<ClarificationQuestion,AthenaError>{
    let prompt=args.get("prompt").and_then(Value::as_str).filter(|s|!s.trim().is_empty()&&s.len()<=16384).ok_or_else(||AthenaError::Config("clarification prompt must contain 1..16384 bytes".into()))?;
    let choices:Vec<athena_contract::ClarificationChoice>=args.get("choices").cloned().map(serde_json::from_value).transpose()?.unwrap_or_default();
    let allow_free_text=args.get("allow_free_text").and_then(Value::as_bool).unwrap_or(true);
    let mut ids=std::collections::HashSet::new();
    if choices.len()>32||choices.iter().any(|c|c.id.is_empty()||c.id.len()>128||c.label.is_empty()||c.label.len()>2048||!ids.insert(c.id.clone()))||(!allow_free_text&&choices.is_empty()) {return Err(AthenaError::Config("clarification needs distinct bounded choices or free text".into()));}
    Ok(ClarificationQuestion{question_id:uuid::Uuid::new_v4().to_string(),session_id:sid.into(),raising_turn_id:turn.into(),call_id:call.into(),prompt:prompt.into(),choices,allow_free_text,
        blocked_operation:args.get("blocked_operation").and_then(Value::as_str).unwrap_or("dependent operations in this batch").chars().take(2048).collect(),blocked_call_ids:blocked,
        status:S::Pending,continuation_status:C::Waiting,answer:None,reason:None})
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Record {
    pub question: ClarificationQuestion,
    pub snapshot: Value,
    pub head: String,
    pub epoch: i64,
    pub token: Option<String>,
    pub owner_pid: u32,
    pub owner_start: String,
}

fn error(message: impl Into<String>) -> AthenaError { AthenaError::Storage(message.into()) }
fn sql(e: rusqlite::Error) -> AthenaError { error(e.to_string()) }
pub(crate) fn configure(c: &Connection) -> Result<(), AthenaError> {
    c.execute_batch("CREATE TABLE IF NOT EXISTS clarification_epochs(session_id TEXT PRIMARY KEY,epoch INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS clarifications(session_id TEXT NOT NULL,question_id TEXT PRIMARY KEY,data TEXT NOT NULL,active INTEGER NOT NULL);
        CREATE UNIQUE INDEX IF NOT EXISTS clarification_active ON clarifications(session_id) WHERE active=1;").map_err(sql)
}
fn epoch(c: &Connection, sid: &str) -> Result<i64, AthenaError> {
    Ok(c.query_row("SELECT epoch FROM clarification_epochs WHERE session_id=?1", [sid], |r|r.get(0)).optional().map_err(sql)?.unwrap_or(0))
}
fn head(c: &Connection, sid: &str) -> Result<Option<String>, AthenaError> {
    c.query_row("SELECT active_turn_id FROM sessions WHERE id=?1", [sid], |r|r.get(0)).map_err(sql)
}
fn row(c: &Connection, sid: &str, qid: Option<&str>, active: bool) -> Result<Option<Record>, AthenaError> {
    let data: Option<String> = c.query_row("SELECT data FROM clarifications WHERE session_id=?1 AND (?2 IS NULL OR question_id=?2) AND (?3=0 OR active=1) ORDER BY rowid DESC LIMIT 1",
        params![sid,qid,active], |r|r.get(0)).optional().map_err(sql)?;
    data.map(|s|serde_json::from_str(&s).map_err(AthenaError::from)).transpose()
}
fn save(c: &Connection, r: &Record) -> Result<(), AthenaError> {
    let active = matches!(r.question.continuation_status, C::Waiting|C::Ready|C::Running|C::NeedsReconciliation);
    c.execute("INSERT INTO clarifications(session_id,question_id,data,active) VALUES(?1,?2,?3,?4) ON CONFLICT(question_id) DO UPDATE SET data=excluded.data,active=excluded.active",
        params![r.question.session_id,r.question.question_id,serde_json::to_string(r)?,active]).map_err(sql)?;
    Ok(())
}
fn transaction<T>(c: &Connection, sid: &str, f: impl FnOnce(&Connection)->Result<T,AthenaError>) -> Result<T,AthenaError> {
    let tx = c.unchecked_transaction().map_err(sql)?;
    // Acquire the SQLite writer before any read: independent kernels cannot
    // both admit a User turn, answer, or claim against a stale read snapshot.
    if tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(sql)? != 1 {
        return Err(error("unknown clarification session"));
    }
    let value=f(&tx)?; tx.commit().map_err(sql)?; Ok(value)
}
async fn run<T:Serialize+DeserializeOwned>(store:&EventStore, f:impl FnOnce(&Connection)->Result<T,AthenaError>+Send+'static)->Result<T,AthenaError> {
    let value=store.clarification_op(Box::new(move|c|Ok(serde_json::to_value(f(c)?)?))).await?;
    Ok(serde_json::from_value(value)?)
}

pub(crate) fn check_user_admission(c:&Connection,sid:&str)->Result<(),AthenaError>{
    if let Some(r)=row(c,sid,None,true)? {
        return Err(AthenaError::Config(format!("clarification {} is {}; answer, continue, or cancel it before a new prompt",r.question.question_id,serde_json::to_string(&r.question.continuation_status)?)));
    }
    Ok(())
}
pub(crate) fn check_fork(c:&Connection,sid:&str,from:&str)->Result<(),AthenaError>{
    if let Some(r)=row(c,sid,None,true)? {
        let mut next=Some(from.to_owned());
        while let Some(id)=next {
            if id==r.question.raising_turn_id { return Err(AthenaError::Config("cannot fork an unresolved clarification batch; answer or cancel it first".into())); }
            next=c.query_row("SELECT parent_id FROM turns WHERE session_id=?1 AND id=?2",params![sid,id],|r|r.get(0)).optional().map_err(sql)?.flatten();
        }
    } Ok(())
}
/// Called inside the same transaction as every explicit branch-head movement.
pub(crate) fn invalidate(c:&Connection,sid:&str)->Result<(),AthenaError>{
    c.execute("INSERT INTO clarification_epochs(session_id,epoch) VALUES(?1,1) ON CONFLICT(session_id) DO UPDATE SET epoch=epoch+1",[sid]).map_err(sql)?;
    if let Some(mut r)=row(c,sid,None,true)? {
        r.question.status=S::Cancelled; r.question.continuation_status=C::Cancelled;
        r.question.reason=Some("stale: active branch moved".into()); r.token=None; save(c,&r)?;
    } Ok(())
}
pub(crate) fn validate_claim(c:&Connection,sid:&str,token:&str)->Result<Record,AthenaError>{
    let r=row(c,sid,None,true)?.ok_or_else(||error("clarification claim no longer active"))?;
    if r.token.as_deref()!=Some(token)||r.question.continuation_status!=C::Running
        ||r.epoch!=epoch(c,sid)?||head(c,sid)?.as_deref()!=Some(r.head.as_str()) {
        return Err(error("stale clarification continuation claim"));
    } Ok(r)
}
pub(crate) fn advance_claim(c:&Connection,sid:&str,token:&str,new_head:&str)->Result<(),AthenaError>{
    let mut r=row(c,sid,None,true)?.ok_or_else(||error("missing continuation claim"))?;
    if r.token.as_deref()!=Some(token)||r.epoch!=epoch(c,sid)? {return Err(error("stale continuation append"));}
    r.head=new_head.into(); save(c,&r)
}
pub(crate) async fn current(store:&EventStore,sid:&str)->Result<Option<ClarificationQuestion>,AthenaError>{
    let sid=sid.to_owned(); run(store,move|c|Ok(row(c,&sid,None,false)?.map(|r|r.question))).await
}
pub(crate) async fn protected_turn(store:&EventStore,sid:&str)->Result<Option<String>,AthenaError>{
    let sid=sid.to_owned();run(store,move|c|Ok(row(c,&sid,None,true)?.map(|r|r.head))).await
}
pub(crate) async fn assert_claim(store:&EventStore,sid:&str,token:&str)->Result<(),AthenaError>{
    let(sid,token)=(sid.to_owned(),token.to_owned());run(store,move|c|transaction(c,&sid,|c|{validate_claim(c,&sid,&token)?;Ok(())})).await
}
pub(crate) async fn create(store:&EventStore,question:ClarificationQuestion,snapshot:Value,old_token:Option<String>)->Result<Record,AthenaError>{
    let sid=question.session_id.clone();
    run(store,move|c|transaction(c,&sid,|c|{
        if let Some(token)=old_token {
            let mut old=validate_claim(c,&question.session_id,&token)?;
            old.question.continuation_status=C::Consumed; old.token=None;save(c,&old)?;
        } else {check_user_admission(c,&question.session_id)?;}
        if head(c,&question.session_id)?.as_deref()!=Some(question.raising_turn_id.as_str()){return Err(error("active branch changed before clarification pause"));}
        let r=Record{head:question.raising_turn_id.clone(),epoch:epoch(c,&question.session_id)?,question,snapshot,token:None,owner_pid:0,owner_start:String::new()};
        save(c,&r)?;Ok(r)
    })).await
}
fn resolution(qid:&str,disposition:D,r:Option<Record>,reason:Option<&str>)->ClarificationResolution {
    ClarificationResolution{question_id:qid.into(),disposition,question:r.map(|r|r.question),reason:reason.map(str::to_owned)}
}
pub(crate) async fn answer(store:&EventStore,sid:&str,qid:&str,answer:ClarificationAnswer)->Result<ClarificationResolution,AthenaError>{
    let(sid,qid)=(sid.to_owned(),qid.to_owned());run(store,move|c|transaction(c,&sid,|c|{
        let Some(mut r)=row(c,&sid,Some(&qid),false)?else{return Ok(resolution(&qid,D::Unknown,None,None));};
        if r.question.reason.as_deref().is_some_and(|s|s.starts_with("stale:")){return Ok(resolution(&qid,D::Stale,Some(r),Some("active branch moved")));}
        if r.question.status==S::Cancelled{return Ok(resolution(&qid,D::Cancelled,Some(r),None));}
        if r.question.status==S::Answered {let d=if r.question.continuation_status==C::Consumed{D::Continued}else{D::Duplicate};return Ok(resolution(&qid,d,Some(r),None));}
        if r.epoch!=epoch(c,&sid)?||head(c,&sid)?.as_deref()!=Some(r.head.as_str()){return Ok(resolution(&qid,D::Stale,Some(r),None));}
        let valid=match &answer{ClarificationAnswer::Choice{choice_id}=>r.question.choices.iter().any(|c|c.id==*choice_id),
            ClarificationAnswer::Text{text}=>r.question.allow_free_text&&!text.trim().is_empty()&&text.len()<=16384&&!text.contains('\0')};
        if !valid{return Err(AthenaError::Config("answer must select an offered choice or provide 1..16384 bytes of permitted free text".into()));}
        r.question.answer=Some(answer);r.question.status=S::Answered;r.question.continuation_status=C::Ready;save(c,&r)?;
        Ok(resolution(&qid,D::Accepted,Some(r),None))
    })).await
}
pub(crate) async fn cancel(store:&EventStore,sid:&str,qid:&str)->Result<ClarificationResolution,AthenaError>{
    let(sid,qid)=(sid.to_owned(),qid.to_owned());run(store,move|c|transaction(c,&sid,|c|{
        let Some(mut r)=row(c,&sid,Some(&qid),false)?else{return Ok(resolution(&qid,D::Unknown,None,None));};
        if r.question.reason.as_deref().is_some_and(|s|s.starts_with("stale:")){return Ok(resolution(&qid,D::Stale,Some(r),None));}
        if r.question.continuation_status==C::Consumed{return Ok(resolution(&qid,D::Continued,Some(r),None));}
        if r.question.continuation_status==C::Running{return Ok(resolution(&qid,D::Busy,Some(r),Some("running continuation must be cancelled through its active session")));}
        r.question.status=S::Cancelled;r.question.continuation_status=C::Cancelled;r.question.reason=Some("cancelled by user".into());r.token=None;save(c,&r)?;
        Ok(resolution(&qid,D::Cancelled,Some(r),None))
    })).await
}
pub(crate) async fn claim(store:&EventStore,sid:&str,qid:&str)->Result<Record,AthenaError>{
    let(sid,qid)=(sid.to_owned(),qid.to_owned());run(store,move|c|transaction(c,&sid,|c|{
        let mut r=row(c,&sid,Some(&qid),true)?.ok_or_else(||AthenaError::Config("clarification is unknown, stale, or already continued".into()))?;
        if r.epoch!=epoch(c,&sid)?||head(c,&sid)?.as_deref()!=Some(r.head.as_str()){return Err(error("stale clarification branch"));}
        if r.question.continuation_status==C::Running {
            if !owner_dead(r.owner_pid,&r.owner_start)?{return Err(AthenaError::Config("clarification continuation is busy".into()));}
        }else if r.question.continuation_status!=C::Ready{return Err(AthenaError::Config("clarification must have one accepted answer before continuation".into()));}
        if r.head!=r.question.raising_turn_id {
            // The original batch already appended its result, or a later
            // provider step began. Its executable cursor cannot be recreated
            // from the pause snapshot. Never replay an older batch.
            r.question.continuation_status=C::NeedsReconciliation;r.question.reason=Some("continuation advanced beyond its recoverable batch boundary; inspect the durable trajectory".into());r.token=None;save(c,&r)?;return Ok(r);
        }
        let ambiguous:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM call_journal WHERE session_id=?1 AND turn_id=?2 AND state='dispatched')",params![sid,r.question.raising_turn_id],|r|r.get(0)).map_err(sql)?;
        if ambiguous {
            r.question.continuation_status=C::NeedsReconciliation;r.question.reason=Some("ambiguous dispatch; reconcile external effects before continuing".into());r.token=None;save(c,&r)?;return Ok(r);
        }
        r.question.continuation_status=C::Running;r.token=Some(uuid::Uuid::new_v4().to_string());r.owner_pid=std::process::id();r.owner_start=process_start(r.owner_pid)?.ok_or_else(||error("cannot establish continuation owner identity"))?;save(c,&r)?;Ok(r)
    })).await
}
/// The worker is known to have stopped. Preserve dispatched uncertainty and
/// permit a new explicit claim only when no external call is in flight.
pub(crate) async fn release(store:&EventStore,sid:&str,token:&str,completed:bool)->Result<(),AthenaError>{
    let(sid,token)=(sid.to_owned(),token.to_owned());run(store,move|c|transaction(c,&sid,|c|{
        let Some(mut r)=row(c,&sid,None,true)? else{return Ok(());};
        if r.token.as_deref()!=Some(token.as_str()){return Ok(());}
        let ambiguous:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM call_journal WHERE session_id=?1 AND turn_id=?2 AND state='dispatched')",params![sid,r.question.raising_turn_id],|r|r.get(0)).map_err(sql)?;
        r.question.continuation_status=if ambiguous||(!completed&&r.head!=r.question.raising_turn_id){C::NeedsReconciliation}else if completed{C::Consumed}else{C::Ready};
        if ambiguous {r.question.reason=Some("ambiguous dispatch; reconcile external effects before continuing".into());}
        else if r.question.continuation_status==C::NeedsReconciliation {r.question.reason=Some("continuation advanced beyond its recoverable batch boundary; inspect the durable trajectory".into());}
        r.token=None;save(c,&r)
    })).await
}

fn owner_dead(pid:u32,start:&str)->Result<bool,AthenaError>{incarnation_is_dead(process_start(pid),start)}
fn incarnation_is_dead(observed:Result<Option<String>,AthenaError>,expected:&str)->Result<bool,AthenaError>{Ok(observed?.as_deref()!=Some(expected))}
#[cfg(windows)]
fn process_start(pid:u32)->Result<Option<String>,AthenaError>{
    use std::ffi::c_void;
    #[repr(C)]#[derive(Default)]struct Time{low:u32,high:u32}
    #[link(name="kernel32")] unsafe extern "system" {
        fn OpenProcess(access:u32,inherit:i32,pid:u32)->*mut c_void;
        fn GetProcessTimes(h:*mut c_void,creation:*mut Time,exit:*mut Time,kernel:*mut Time,user:*mut Time)->i32;
        fn GetExitCodeProcess(h:*mut c_void,code:*mut u32)->i32;
        fn CloseHandle(h:*mut c_void)->i32;
        fn GetLastError()->u32;
    }
    unsafe {
        let h=OpenProcess(0x1000,0,pid);
        if h.is_null(){let e=GetLastError();return if e==87{Ok(None)}else{Err(error(format!("cannot prove continuation owner liveness: Windows {e}")))};}
        let mut code=0;let live=GetExitCodeProcess(h,&mut code);
        let(mut a,mut b,mut d,mut e)=(Time::default(),Time::default(),Time::default(),Time::default());
        let ok=GetProcessTimes(h,&mut a,&mut b,&mut d,&mut e);CloseHandle(h);
        if live==0||ok==0{return Err(error("cannot prove continuation owner incarnation"));}
        Ok((code==259).then(||format!("{}:{}",a.high,a.low)))
    }
}
#[cfg(not(windows))]
fn process_start(pid:u32)->Result<Option<String>,AthenaError>{
    match std::fs::read_to_string(format!("/proc/{pid}/stat")){
        Ok(s)=>parse_process_start(&s).map(Some),
        Err(e)if e.kind()==std::io::ErrorKind::NotFound=>Ok(None),
        Err(e)=>Err(error(format!("cannot prove continuation owner incarnation: {e}"))),
    }
}
#[cfg(not(windows))]
fn parse_process_start(s:&str)->Result<String,AthenaError>{
    s.rsplit_once(')').and_then(|(_,s)|s.split_whitespace().nth(19)).filter(|s|s.parse::<u64>().is_ok()).map(str::to_owned).ok_or_else(||error("cannot parse continuation owner incarnation"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{ContentBlock,ConversationTurn,TurnRole};
    fn turn(id:&str,parent:Option<&str>,role:TurnRole)->ConversationTurn{ConversationTurn{id:id.into(),parent_id:parent.map(str::to_owned),role,blocks:vec![ContentBlock::Text{text:id.into(),cache_control:None}],created_at:chrono::Utc::now(),pinned:false,folded_into_turn_id:None}}
    async fn fixture()->(tempfile::TempDir,EventStore,ClarificationQuestion){
        let dir=tempfile::tempdir().unwrap();let store=EventStore::open(dir.path().join("state.db")).unwrap();
        store.create_session("s",dir.path(),"New session").await.unwrap();
        store.append_turn("s",turn("u",None,TurnRole::User)).await.unwrap();
        store.append_turn("s",turn("a",Some("u"),TurnRole::Assistant)).await.unwrap();
        let q=question("s","a","q",&serde_json::json!({"prompt":"Which?","choices":[{"id":"yes","label":"Yes"}],"allow_free_text":false}),vec!["write".into()]).unwrap();
        create(&store,q.clone(),Value::Null,None).await.unwrap();(dir,store,q)
    }
    fn yes()->ClarificationAnswer{ClarificationAnswer::Choice{choice_id:"yes".into()}}
    #[tokio::test]
    async fn independent_kernels_answer_once_and_block_new_user_atomically(){
        let(dir,a,q)=fixture().await;let b=EventStore::open(dir.path().join("state.db")).unwrap();
        let(x,y)=tokio::join!(answer(&a,"s",&q.question_id,yes()),answer(&b,"s",&q.question_id,yes()));
        let dispositions=[x.unwrap().disposition,y.unwrap().disposition];
        assert_eq!(dispositions.iter().filter(|d|**d==D::Accepted).count(),1);
        assert_eq!(dispositions.iter().filter(|d|**d==D::Duplicate).count(),1);
        assert!(b.append_turn("s",turn("forbidden",Some("a"),TurnRole::User)).await.is_err());
        let(x,y)=tokio::join!(claim(&a,"s",&q.question_id),claim(&b,"s",&q.question_id));
        assert_eq!(usize::from(x.is_ok())+usize::from(y.is_ok()),1);
    }
    #[tokio::test]
    async fn clarification_pause_and_new_user_have_one_atomic_admission_winner(){
        let dir=tempfile::tempdir().unwrap();let a=EventStore::open(dir.path().join("state.db")).unwrap();
        a.create_session("s",dir.path(),"New session").await.unwrap();
        a.append_turn("s",turn("u",None,TurnRole::User)).await.unwrap();
        a.append_turn("s",turn("a",Some("u"),TurnRole::Assistant)).await.unwrap();
        let b=EventStore::open(dir.path().join("state.db")).unwrap();
        let q=question("s","a","q",&serde_json::json!({"prompt":"Which?"}),vec![]).unwrap();
        let(pause,user)=tokio::join!(create(&a,q,Value::Null,None),b.append_turn("s",turn("new",Some("a"),TurnRole::User)));
        assert_eq!(usize::from(pause.is_ok())+usize::from(user.is_ok()),1);
        assert_eq!(current(&a,"s").await.unwrap().is_some(),pause.is_ok());
        assert_eq!(a.turns("s").await.unwrap().last().unwrap().id,if pause.is_ok(){"a"}else{"new"});
    }
    #[test]
    fn clarification_unknown_incarnation_is_never_proof_of_owner_death(){
        assert!(incarnation_is_dead(Err(error("malformed or inaccessible incarnation")),"known").is_err());
        assert!(!incarnation_is_dead(Ok(Some("known".into())),"known").unwrap());
        assert!(incarnation_is_dead(Ok(None),"known").unwrap());
        assert!(incarnation_is_dead(Ok(Some("new incarnation".into())),"known").unwrap());
    }
    #[tokio::test]
    async fn branch_aba_invalidates_answer_and_old_dispatch_claim(){
        let(_dir,s,q)=fixture().await;answer(&s,"s",&q.question_id,yes()).await.unwrap();
        let r=claim(&s,"s",&q.question_id).await.unwrap();let token=r.token.unwrap();
        s.restore_to_turn("s","u").await.unwrap();s.restore_to_turn("s","a").await.unwrap();
        assert_eq!(answer(&s,"s",&q.question_id,yes()).await.unwrap().disposition,D::Stale);
        assert!(s.completion_fenced(crate::store::CallJournalCompletion{session_id:"s".into(),turn_id:"a".into(),call_id:"q".into(),output:athena_contract::ToolOutput{output:"stale".into(),is_error:false,metadata:Default::default()},execution_status:None},token.clone()).await.is_err());
        assert!(s.append_turn_fenced("s".into(),turn("old",Some("a"),TurnRole::Tool),token).await.is_err());
        assert_eq!(s.turns("s").await.unwrap().last().unwrap().id,"a");
    }
    #[tokio::test]
    async fn cancellation_and_fork_policy_survive_reopen(){
        let(dir,s,q)=fixture().await;assert!(s.fork_session("s","a").await.is_err());
        assert_eq!(cancel(&s,"s",&q.question_id).await.unwrap().disposition,D::Cancelled);
        let reopened=EventStore::open(dir.path().join("state.db")).unwrap();
        assert_eq!(current(&reopened,"s").await.unwrap().unwrap().continuation_status,C::Cancelled);
        assert_eq!(answer(&reopened,"s",&q.question_id,yes()).await.unwrap().disposition,D::Cancelled);
        assert_eq!(answer(&reopened,"s","foreign",yes()).await.unwrap().disposition,D::Unknown);
    }
    #[tokio::test]
    async fn claim_process_fixture(){
        let Ok(path)=std::env::var("ATHENA_TEST_CLAIM_DB") else{return;};
        let store=EventStore::open(path).unwrap();let q=current(&store,"s").await.unwrap().unwrap();
        let r=claim(&store,"s",&q.question_id).await.unwrap();
        std::fs::write(std::env::var("ATHENA_TEST_CLAIM_TOKEN").unwrap(),r.token.unwrap()).unwrap();
    }
    #[tokio::test]
    async fn dead_process_claim_before_dispatch_is_reclaimed_and_old_token_fenced(){
        let(dir,s,q)=fixture().await;answer(&s,"s",&q.question_id,yes()).await.unwrap();
        s.journal_intent(crate::store::CallJournalIntent{session_id:"s".into(),turn_id:"a".into(),call_id:"write".into(),tool_name:"write_file".into(),requested_args:Value::Null}).await.unwrap();
        let token_path=dir.path().join("token");
        let output=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","clarification::tests::claim_process_fixture","--nocapture"])
            .env("ATHENA_TEST_CLAIM_DB",dir.path().join("state.db")).env("ATHENA_TEST_CLAIM_TOKEN",&token_path).output().unwrap();
        assert!(output.status.success(),"{}",String::from_utf8_lossy(&output.stderr));
        let old=std::fs::read_to_string(token_path).unwrap();let r=claim(&s,"s",&q.question_id).await.unwrap();let token=r.token.unwrap();assert_ne!(old,token);
        let dispatch=crate::store::CallJournalDispatch{session_id:"s".into(),turn_id:"a".into(),call_id:"write".into(),effective_args:Value::Null};
        assert!(s.dispatch_fenced(dispatch.clone(),old).await.is_err());
        s.dispatch_fenced(dispatch.clone(),token.clone()).await.unwrap();
        assert!(s.dispatch_fenced(dispatch,token.clone()).await.is_err(),"intent-to-dispatch is a CAS");
        release(&s,"s",&token,false).await.unwrap();
        assert_eq!(current(&s,"s").await.unwrap().unwrap().continuation_status,C::NeedsReconciliation);
        assert!(claim(&s,"s",&q.question_id).await.is_err());
    }
    #[cfg(not(windows))]
    #[test]
    fn malformed_existing_process_is_unknown_not_dead(){assert!(parse_process_start("malformed").is_err());}
}
