//! Deterministic 256-bucket signed feature hashing; no network or model required.

use chrono::{DateTime, Utc};
use xxhash_rust::xxh3::xxh3_64;

const BUCKETS: usize = 256;

/// Sparse storage uses three bytes per occupied bucket (u8 index, i16 weight).
#[derive(Debug, Clone)]
pub(crate) struct FeatureVector(pub(crate) [i16; BUCKETS]);

pub(crate) fn tokens(text: &str) -> Vec<String> {
    text.split(|ch: char| !ch.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(str::to_lowercase)
        .collect()
}

// Explicit concept aliases complement spelling similarity. This local heuristic
// does not provide arbitrary semantic inference like a trained embedding model.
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
        let words = tokens(text);
        let mut vector = Self([0; BUCKETS]);
        for word in &words {
            vector.add(&format!("t:{}", concept(word)), 4);
            let chars: Vec<char> = format!("^{word}$").chars().collect();
            for trigram in chars.windows(3) {
                vector.add(&format!("c:{}", trigram.iter().collect::<String>()), 1);
            }
        }
        for pair in words.windows(2) {
            vector.add(&format!("s:{} {}", concept(&pair[0]), concept(&pair[1])), 2);
        }
        vector
    }

    fn add(&mut self, feature: &str, weight: i16) {
        let hash = xxh3_64(feature.as_bytes());
        let index = (hash & 255) as usize;
        let signed = if hash & 256 == 0 { weight } else { -weight };
        self.0[index] = self.0[index].saturating_add(signed);
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (bucket, weight) in self.0.iter().enumerate().filter(|(_, value)| **value != 0) {
            bytes.push(bucket as u8);
            bytes.extend_from_slice(&weight.to_le_bytes());
        }
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() % 3 != 0 {
            return None;
        }
        let mut vector = Self([0; BUCKETS]);
        let mut seen = [false; BUCKETS];
        for chunk in bytes.chunks_exact(3) {
            let bucket = chunk[0] as usize;
            if seen[bucket] {
                return None;
            }
            seen[bucket] = true;
            vector.0[bucket] = i16::from_le_bytes([chunk[1], chunk[2]]);
        }
        Some(vector)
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
) -> f64 {
    let age_days = (now - updated).num_seconds().max(0) as f64 / 86_400.0;
    f64::from(confidence) * (-age_days / 90.0).exp()
}

/// Quote every token to keep FTS operators and malformed user syntax inert.
pub(crate) fn fts_query(text: &str) -> String {
    tokens(text)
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
        assert_eq!(vector.0, FeatureVector::decode(&vector.encode()).unwrap().0);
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
    fn quoted_queries_and_decay_are_bounded() {
        assert_eq!(
            fts_query("foo OR \"bar\" *"),
            "\"foo\" OR \"or\" OR \"bar\""
        );
        let now = Utc::now();
        let older = now - chrono::Duration::days(90);
        assert!((decayed_confidence(1.0, older, now) - (-1.0_f64).exp()).abs() < 1e-10);
        assert_eq!(
            decayed_confidence(0.5, now + chrono::Duration::days(1), now),
            0.5
        );
    }
}
