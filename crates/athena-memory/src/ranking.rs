//! Deterministic feature hashing for offline lexical and vector ranking.

use athena_contract::MemoryCategory;
use chrono::{DateTime, Utc};
use xxhash_rust::xxh3::xxh3_64;

const BUCKETS: usize = 1024;
const VECTOR_HEADER: &[u8; 6] = b"ATHFV1";

/// Signed hashed features. The compact encoding includes a version marker;
/// decoding also accepts the former three-byte 256-bucket representation.
#[derive(Debug, Clone)]
pub(crate) struct FeatureVector(pub(crate) [i16; BUCKETS]);

fn is_cjk(ch: char) -> bool {
    matches!(ch as u32, 0x3040..=0x30ff | 0x3400..=0x9fff | 0xac00..=0xd7af)
}

pub(crate) fn tokens(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut word = String::new();
    let flush = |word: &mut String, tokens: &mut Vec<String>| {
        if !word.is_empty() {
            tokens.push(word.to_lowercase());
            word.clear();
        }
    };
    let chars: Vec<char> = text.chars().collect();
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if is_cjk(ch) {
            flush(&mut word, &mut tokens);
            let start = index;
            while index < chars.len() && is_cjk(chars[index]) {
                index += 1;
            }
            let run = &chars[start..index];
            if run.len() == 1 {
                tokens.push(run.iter().collect());
            } else {
                tokens.extend(run.windows(2).map(|pair| pair.iter().collect()));
            }
            continue;
        }
        if ch.is_alphanumeric() || ((ch == '+' || ch == '#') && !word.is_empty()) {
            word.push(ch);
        } else {
            flush(&mut word, &mut tokens);
        }
        index += 1;
    }
    flush(&mut word, &mut tokens);
    tokens
}

// Explicit concept aliases complement spelling similarity.
fn concept(token: &str) -> &str {
    match token {
        "concurrent" | "concurrency" | "parallel" | "simultaneous" => "parallel",
        "persist" | "persistent" | "persistence" | "durable" => "persist",
        "failure" | "failed" | "failing" | "error" | "errors" => "failure",
        "tests" | "testing" | "test" | "verify" | "verification" => "test",
        "configuration" | "configure" | "config" | "settings" => "config",
        "database" | "databases" | "db" => "database",
        "preferences" | "preference" | "prefer" => "prefer",
        _ => token,
    }
}

impl FeatureVector {
    pub(crate) fn from_text(text: &str) -> Self {
        Self::from_parts("", text)
    }

    pub(crate) fn from_entry(key: &str, content: &str) -> Self {
        Self::from_parts(key, content)
    }

    fn from_parts(key: &str, content: &str) -> Self {
        let mut vector = Self([0; BUCKETS]);
        for (text, multiplier) in [(key, 3), (content, 1)] {
            let words = tokens(text);
            for word in &words {
                let token_weight = if word.chars().all(is_cjk) { 16 } else { 4 };
                vector.add(&format!("t:{}", concept(word)), token_weight * multiplier);
                let chars: Vec<char> = format!("^{word}$").chars().collect();
                for trigram in chars.windows(3) {
                    vector.add(
                        &format!("c:{}", trigram.iter().collect::<String>()),
                        multiplier,
                    );
                }
            }
            for pair in words.windows(2) {
                vector.add(
                    &format!("s:{} {}", concept(&pair[0]), concept(&pair[1])),
                    2 * multiplier,
                );
            }
        }
        vector
    }

    fn add(&mut self, feature: &str, weight: i16) {
        let hash = xxh3_64(feature.as_bytes());
        let index = (hash as usize) & (BUCKETS - 1);
        let signed = if hash & 1024 == 0 { weight } else { -weight };
        self.0[index] = self.0[index].saturating_add(signed);
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = VECTOR_HEADER.to_vec();
        for (bucket, weight) in self.0.iter().enumerate().filter(|(_, value)| **value != 0) {
            bytes.extend_from_slice(&(bucket as u16).to_le_bytes());
            bytes.extend_from_slice(&weight.to_le_bytes());
        }
        bytes
    }

    /// The bool reports that a legacy vector was decoded and should be
    /// recomputed from the entry's key and content.
    pub(crate) fn decode(bytes: &[u8]) -> Option<(Self, bool)> {
        if bytes.starts_with(VECTOR_HEADER) {
            let payload = &bytes[VECTOR_HEADER.len()..];
            let (chunks, remainder) = payload.as_chunks::<4>();
            if !remainder.is_empty() {
                return None;
            }
            let mut vector = Self([0; BUCKETS]);
            let mut seen = [false; BUCKETS];
            for chunk in chunks {
                let bucket = usize::from(u16::from_le_bytes([chunk[0], chunk[1]]));
                if bucket >= BUCKETS || seen[bucket] {
                    return None;
                }
                seen[bucket] = true;
                vector.0[bucket] = i16::from_le_bytes([chunk[2], chunk[3]]);
            }
            Some((vector, false))
        } else {
            let (chunks, remainder) = bytes.as_chunks::<3>();
            if !remainder.is_empty() {
                return None;
            }
            let mut vector = Self([0; BUCKETS]);
            let mut seen = [false; 256];
            for chunk in chunks {
                let bucket = usize::from(chunk[0]);
                if seen[bucket] {
                    return None;
                }
                seen[bucket] = true;
                vector.0[bucket] = i16::from_le_bytes([chunk[1], chunk[2]]);
            }
            Some((vector, true))
        }
    }

    pub(crate) fn cosine(&self, other: &Self) -> f64 {
        let (mut dot, mut left, mut right) = (0.0, 0.0, 0.0);
        for (&a, &b) in self.0.iter().zip(other.0.iter()) {
            let (a, b) = (f64::from(a), f64::from(b));
            dot += a * b;
            left += a * a;
            right += b * b;
        }
        if left == 0.0 || right == 0.0 {
            0.0
        } else {
            (dot / (left * right).sqrt()).clamp(-1.0, 1.0)
        }
    }
}

pub(crate) fn decayed_confidence(
    confidence: f32,
    updated: DateTime<Utc>,
    now: DateTime<Utc>,
    category: MemoryCategory,
) -> f64 {
    let half_life_days = match category {
        MemoryCategory::UserPreference => 365.0,
        MemoryCategory::ArchitectureFact => 180.0,
        MemoryCategory::BugPostmortem | MemoryCategory::CommandRecipe => 90.0,
    };
    let age_days = (now - updated).num_seconds().max(0) as f64 / 86_400.0;
    f64::from(confidence) * (-age_days / half_life_days).exp()
}

/// Quote every token to keep FTS operators and malformed user syntax inert.
pub(crate) fn fts_query(text: &str) -> String {
    let bool_words = ["OR", "AND", "NOT", "NEAR"];
    let uppercase: Vec<String> = text
        .split(|ch: char| !ch.is_alphanumeric())
        .filter(|word| bool_words.contains(word))
        .map(str::to_lowercase)
        .collect();
    let mut words = tokens(text);
    let only_boolean = !words.is_empty() && words.iter().all(|word| uppercase.contains(word));
    if !only_boolean {
        words.retain(|word| !uppercase.contains(word));
    }
    words
        .into_iter()
        .take(64)
        .map(|word| format!("\"{word}\""))
        .collect::<Vec<_>>()
        .join(" OR ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_features_are_stable_and_typo_tolerant() {
        let vector = FeatureVector::from_text("PostgreSQL transactions");
        assert_eq!(
            vector.0,
            FeatureVector::decode(&vector.encode()).unwrap().0 .0
        );
        assert_eq!(
            vector.0,
            FeatureVector::from_text("POSTGRESQL transactions").0
        );
        let typo = FeatureVector::from_text("postgreql transations");
        assert!(vector.cosine(&typo) > 0.1);
        assert!(vector.cosine(&typo) > vector.cosine(&FeatureVector::from_text("purple bananas")));
        assert!(FeatureVector::decode(&[1, 2]).is_none());
        assert!(FeatureVector::decode(&[1, 2, 0, 1, 3, 0]).is_none());
    }

    #[test]
    fn cjk_and_technical_tokens_survive_tokenization() {
        assert_eq!(tokens("C++ C# F#"), ["c++", "c#", "f#"]);
        assert_eq!(
            tokens("长句回答配置"),
            ["长句", "句回", "回答", "答配", "配置"]
        );
        assert_eq!(tokens("答"), ["答"]);
        assert!(
            FeatureVector::from_text("回答配置说明").cosine(&FeatureVector::from_text("回答"))
                > 0.2
        );
        let similarity = FeatureVector::from_text("回答")
            .cosine(&FeatureVector::from_entry("配置说明", "长句回答配置示例"));
        assert!(similarity > 0.12, "CJK feature similarity was {similarity}");
    }

    #[test]
    fn legacy_vector_blobs_decode_and_new_vectors_use_key_weighting() {
        let vector = FeatureVector::from_text("old vector compatibility");
        let mut legacy = Vec::new();
        for (bucket, weight) in vector.0[..256].iter().enumerate() {
            if *weight != 0 {
                legacy.push(bucket as u8);
                legacy.extend_from_slice(&weight.to_le_bytes());
            }
        }
        let (decoded, was_legacy) = FeatureVector::decode(&legacy).unwrap();
        assert!(was_legacy);
        assert_eq!(&decoded.0[..256], &vector.0[..256]);
        assert!(decoded.0[256..].iter().all(|weight| *weight == 0));

        let key_weighted = FeatureVector::from_entry("distinctive", "");
        let content_weighted = FeatureVector::from_text("distinctive");
        let key_magnitude: i32 = key_weighted
            .0
            .iter()
            .map(|weight| i32::from(weight.abs()))
            .sum();
        let content_magnitude: i32 = content_weighted
            .0
            .iter()
            .map(|weight| i32::from(weight.abs()))
            .sum();
        assert_eq!(key_magnitude, content_magnitude * 3);
    }

    #[test]
    fn quoted_queries_filter_uppercase_fts_operators_and_decay_by_category() {
        assert_eq!(fts_query("foo OR \"bar\" *"), r#""foo" OR "bar""#);
        assert_eq!(fts_query("OR AND"), r#""or" OR "and""#);
        let now = Utc::now();
        let older = now - chrono::Duration::days(90);
        assert!(
            (decayed_confidence(1.0, older, now, MemoryCategory::BugPostmortem) - (-1.0_f64).exp())
                .abs()
                < 1e-10
        );
        assert!(
            (decayed_confidence(1.0, older, now, MemoryCategory::UserPreference)
                - (-90.0_f64 / 365.0).exp())
            .abs()
                < 1e-10
        );
        assert_eq!(
            decayed_confidence(
                0.5,
                now + chrono::Duration::days(1),
                now,
                MemoryCategory::ArchitectureFact
            ),
            0.5
        );
    }
}
