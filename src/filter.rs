use crate::client::{JevClient, JevClientError};
use crate::presets::PresetConfig;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// High-level disposition for an evaluated record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum RowOutcome {
    Keep,
    #[default]
    Reject,
    Error,
}

/// Cleaned text returned by host sanity pre-filtering along with truncation state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanityResult {
    pub text: String,
    pub truncated: bool,
}

/// Outcome of evaluating a single record.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CurateVerdict {
    pub passed: bool,
    pub rejection_reasons: Vec<String>,
    pub scores: HashMap<String, f64>,
    pub nouls: HashMap<String, f64>,
    #[serde(default)]
    pub choices: HashMap<String, String>,
    #[serde(default)]
    pub probabilities: HashMap<String, HashMap<String, f64>>,
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub outcome: RowOutcome,
    #[serde(default)]
    pub is_fatal_error: bool,
}

/// Filter engine running host sanity checks and Jev fan-out evaluations.
pub struct CurateFilter {
    client: JevClient,
    preset: PresetConfig,
    max_chars_per_row: usize,
}

impl CurateFilter {
    pub fn new(client: JevClient, preset: PresetConfig) -> Self {
        Self {
            client,
            preset,
            max_chars_per_row: 32_000, // ~8,000 tokens ceiling to prevent context rot
        }
    }

    fn is_meaningful_char(c: char) -> bool {
        if c.is_alphanumeric() || c.is_alphabetic() || c.is_numeric() {
            return true;
        }
        matches!(
            c,
            // Combining Diacritical Marks & Extensions
            '\u{0300}'..='\u{036F}'
                | '\u{1AB0}'..='\u{1AFF}'
                | '\u{1DC0}'..='\u{1DFF}'
                | '\u{20D0}'..='\u{20FF}'
                | '\u{FE20}'..='\u{FE2F}'
                // Hebrew, Arabic, Devanagari combining marks & virama
                | '\u{0591}'..='\u{05C7}'
                | '\u{0610}'..='\u{061A}'
                | '\u{064B}'..='\u{065F}'
                | '\u{0670}'
                | '\u{06D6}'..='\u{06ED}'
                | '\u{0900}'..='\u{0903}'
                | '\u{093A}'..='\u{094F}'
                | '\u{0951}'..='\u{0957}'
                | '\u{0962}'..='\u{0963}'
                // Kana voicing marks
                | '\u{3099}'..='\u{309A}'
                // Mathematical symbols, operators, arrows, letterlike symbols, super/subscripts
                | '\u{2070}'..='\u{209F}'
                | '\u{2100}'..='\u{214F}'
                | '\u{2190}'..='\u{21FF}'
                | '\u{2200}'..='\u{22FF}'
                | '\u{27C0}'..='\u{27EF}'
                | '\u{2980}'..='\u{29FF}'
                | '\u{2A00}'..='\u{2AFF}'
        )
    }

    pub fn pre_filter_sanity(&self, text: &str) -> Result<String, String> {
        self.pre_filter_sanity_ex(text).map(|res| res.text)
    }

    pub fn pre_filter_sanity_ex(&self, text: &str) -> Result<SanityResult, String> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err("Empty or whitespace-only record".to_string());
        }

        let total_chars = trimmed.chars().count();
        if total_chars < 10 {
            return Err("Record too short (< 10 chars)".to_string());
        }

        // Check for repetitive symbol flood using Unicode character counts (not UTF-8 bytes)
        let non_symbol_count = trimmed
            .chars()
            .filter(|&c| Self::is_meaningful_char(c))
            .count();
        if non_symbol_count == 0
            || (total_chars > 100 && (non_symbol_count as f64 / total_chars as f64) < 0.20)
        {
            return Err("Repetitive non-alphanumeric symbol flood".to_string());
        }

        // Strip blank/padding lines and trailing whitespace, preserving leading indentation,
        // then enforce hard ceiling at a char boundary so truncation never panics or silently alters bytes.
        let stripped: Vec<&str> = text
            .lines()
            .map(|l| l.trim_end())
            .filter(|l| !l.trim().is_empty())
            .collect();
        if stripped.is_empty() {
            return Err("Record has no content lines".to_string());
        }
        let joined = stripped.join("\n");
        if joined.len() > self.max_chars_per_row {
            let mut cut = self.max_chars_per_row;
            while cut > 0 && !joined.is_char_boundary(cut) {
                cut -= 1;
            }
            return Ok(SanityResult {
                text: joined[..cut].to_string(),
                truncated: true,
            });
        }

        Ok(SanityResult {
            text: joined,
            truncated: false,
        })
    }

    fn has_prefixed_token(
        text: &str,
        prefix: &[u8],
        sub_prefixes: &[&[u8]],
        min_token_len: usize,
    ) -> bool {
        let bytes = text.as_bytes();
        let mut i = 0;
        while i + prefix.len() <= bytes.len() {
            if &bytes[i..i + prefix.len()] == prefix {
                let boundary_ok =
                    i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
                if boundary_ok {
                    let mut rest = &bytes[i + prefix.len()..];
                    for sub in sub_prefixes {
                        if rest.starts_with(sub) {
                            rest = &rest[sub.len()..];
                            break;
                        }
                    }
                    let token_len = rest
                        .iter()
                        .take_while(|&&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                        .count();
                    if token_len >= min_token_len {
                        return true;
                    }
                }
            }
            i += 1;
        }
        false
    }

    fn has_akia_secret(text: &str) -> bool {
        let bytes = text.as_bytes();
        let mut i = 0;
        while i + 20 <= bytes.len() {
            if &bytes[i..i + 4] == b"AKIA" {
                let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
                let right_ok = i + 20 == bytes.len()
                    || !(bytes[i + 20].is_ascii_digit() || bytes[i + 20].is_ascii_uppercase());
                if left_ok
                    && right_ok
                    && bytes[i + 4..i + 20]
                        .iter()
                        .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
                {
                    return true;
                }
            }
            i += 1;
        }
        false
    }

    fn has_pem_private_key(text: &str) -> bool {
        let mut rest = text;
        while let Some(idx) = rest.find("-----BEGIN ") {
            let after_begin = &rest[idx + "-----BEGIN ".len()..];
            if let Some(end_idx) = after_begin.find("-----") {
                let label = &after_begin[..end_idx];
                if !label.contains('\n') && !label.contains('\r') && label.ends_with("PRIVATE KEY")
                {
                    return true;
                }
            }
            rest = after_begin;
        }
        false
    }

    pub fn secret_scan(text: &str) -> Option<String> {
        if Self::has_prefixed_token(
            text,
            b"sk-",
            &[
                b"proj-".as_slice(),
                b"live-".as_slice(),
                b"test-".as_slice(),
            ],
            16,
        ) {
            return Some("secret pattern sk- token detected".to_string());
        }
        for (prefix, label) in [
            (b"ts_".as_slice(), "ts_"),
            (b"hf_".as_slice(), "hf_"),
            (b"github_pat_".as_slice(), "github_pat_"),
            (b"glpat-".as_slice(), "glpat-"),
        ] {
            if Self::has_prefixed_token(text, prefix, &[], 16) {
                return Some(format!("secret pattern {} token detected", label));
            }
        }
        if Self::has_pem_private_key(text) {
            return Some("secret pattern PEM private key detected".to_string());
        }
        let lower = text.to_lowercase();
        for pat in ["ghp_", "gho_", "aws_access_key", "typesafe_api_key"] {
            if lower.contains(pat) {
                return Some(format!("secret pattern {} detected", pat));
            }
        }
        if Self::has_akia_secret(text) {
            return Some("possible AWS key".to_string());
        }
        None
    }

    fn run_host_prefilters(
        &self,
        text: &str,
    ) -> std::result::Result<SanityResult, Box<CurateVerdict>> {
        if let Some(reason) = Self::secret_scan(text) {
            return Err(Box::new(CurateVerdict {
                passed: false,
                rejection_reasons: vec![format!("Secret scan: {}", reason)],
                outcome: RowOutcome::Reject,
                ..Default::default()
            }));
        }
        match self.pre_filter_sanity_ex(text) {
            Ok(sanity) => Ok(sanity),
            Err(reason) => Err(Box::new(CurateVerdict {
                passed: false,
                rejection_reasons: vec![format!("Host sanity failure: {}", reason)],
                outcome: RowOutcome::Reject,
                ..Default::default()
            })),
        }
    }

    fn is_fatal_jev_error(err: &anyhow::Error) -> bool {
        if let Some(client_err) = err.downcast_ref::<JevClientError>() {
            return client_err.is_fatal();
        }
        let msg = err.to_string();
        msg.contains("HTTP 401")
            || msg.contains("HTTP 402")
            || msg.contains("HTTP 403")
            || msg.contains("HTTP 404")
    }

    /// Runs host-only checks (`secret_scan` and `pre_filter_sanity_ex`) without calling Jev.
    pub fn evaluate_dry_run(&self, text: &str) -> CurateVerdict {
        match self.run_host_prefilters(text) {
            Ok(sanity) => CurateVerdict {
                passed: true,
                truncated: sanity.truncated,
                outcome: RowOutcome::Keep,
                ..Default::default()
            },
            Err(verdict) => *verdict,
        }
    }

    pub async fn evaluate_record(&self, text: &str) -> Result<CurateVerdict> {
        let sanity = match self.run_host_prefilters(text) {
            Ok(s) => s,
            Err(verdict) => return Ok(*verdict),
        };

        let state = serde_json::json!({
            "text": sanity.text
        });

        let eval_out = match self
            .client
            .evaluate_detailed(state, &self.preset.questions)
            .await
        {
            Ok(out) => out,
            Err(e) => {
                return Ok(CurateVerdict {
                    passed: false,
                    rejection_reasons: vec![format!("Jev evaluation failed: {}", e)],
                    truncated: sanity.truncated,
                    outcome: RowOutcome::Error,
                    is_fatal_error: Self::is_fatal_jev_error(&e),
                    ..Default::default()
                });
            }
        };
        let answers = eval_out.answers;
        let input_tokens = eval_out.input_tokens;
        let output_tokens = eval_out.output_tokens;

        let mut scores = HashMap::new();
        let mut nouls = HashMap::new();
        let mut choices = HashMap::new();
        let mut probabilities = HashMap::new();
        for (q_name, ans) in &answers {
            if let Some(s) = ans.score {
                scores.insert(q_name.clone(), s);
            }
            if let Some(n) = ans.noul {
                nouls.insert(q_name.clone(), n);
            }
            if let Some(ref c) = ans.choice {
                choices.insert(q_name.clone(), c.clone());
            }
            if let Some(ref p) = ans.probabilities {
                probabilities.insert(q_name.clone(), p.clone());
            }
        }

        let mut active_gates: usize = 0;
        let mut passed_gates: usize = 0;
        let mut gate_failures = Vec::new();

        for (q_name, threshold) in &self.preset.reject_nouls {
            active_gates += 1;
            let gate_ok = match answers.get(q_name).and_then(|a| a.noul) {
                Some(noul_val) if noul_val.is_finite() && noul_val < *threshold => true,
                Some(noul_val) => {
                    gate_failures.push(format!(
                        "{}: probability {:.2} exceeded rejection ceiling {:.2}",
                        q_name, noul_val, threshold
                    ));
                    false
                }
                None => {
                    gate_failures.push(format!("{}: answer missing, rejecting", q_name));
                    false
                }
            };
            if gate_ok {
                passed_gates += 1;
            }
        }

        for (q_name, min_score) in &self.preset.min_scores {
            active_gates += 1;
            let gate_ok = match answers.get(q_name).and_then(|a| a.score) {
                Some(score_val) if score_val.is_finite() && score_val >= *min_score => true,
                Some(score_val) => {
                    gate_failures.push(format!(
                        "{}: score {:.1} below minimum requirement {:.1}",
                        q_name, score_val, min_score
                    ));
                    false
                }
                None => {
                    gate_failures.push(format!("{}: answer missing, rejecting", q_name));
                    false
                }
            };
            if gate_ok {
                passed_gates += 1;
            }
        }

        for (q_name, allowed) in &self.preset.allowed_choices {
            if allowed.is_empty() {
                continue;
            }
            active_gates += 1;
            let gate_ok = match answers.get(q_name).and_then(|a| a.choice.as_ref()) {
                Some(ch) if allowed.contains(ch) => true,
                Some(ch) => {
                    gate_failures.push(format!(
                        "{}: choice '{}' not in allowed {:?}, rejecting",
                        q_name, ch, allowed
                    ));
                    false
                }
                None => {
                    gate_failures.push(format!("{}: choice answer missing, rejecting", q_name));
                    false
                }
            };
            if gate_ok {
                passed_gates += 1;
            }
        }

        let mut confidence_failures = Vec::new();
        for (q_name, ans) in &answers {
            if ans.noul.is_some() && ans.score.is_none() && ans.choice.is_none() {
                continue; // Noul answer, no confidence field per API
            }
            match ans.confidence {
                Some(conf) if !conf.is_finite() || conf < self.preset.min_confidence => {
                    confidence_failures.push(format!(
                        "{}: confidence {:.2} below floor {:.2}, rejecting",
                        q_name, conf, self.preset.min_confidence
                    ));
                }
                None => {
                    confidence_failures.push(format!(
                        "{}: confidence missing (fail-closed), rejecting",
                        q_name
                    ));
                }
                _ => {}
            }
        }

        let mut passed = if self.preset.policy == "any" && active_gates > 0 {
            passed_gates > 0
        } else {
            gate_failures.is_empty()
        };
        let mut rejection_reasons = if passed { Vec::new() } else { gate_failures };

        if !confidence_failures.is_empty() {
            passed = false;
            rejection_reasons.extend(confidence_failures);
        }

        let outcome = if passed {
            RowOutcome::Keep
        } else {
            RowOutcome::Reject
        };

        Ok(CurateVerdict {
            passed,
            rejection_reasons,
            scores,
            nouls,
            choices,
            probabilities,
            input_tokens,
            output_tokens,
            truncated: sanity.truncated,
            outcome,
            is_fatal_error: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pre_filter_drops_blanks_and_symbol_floods() {
        let client = JevClient::new("dummy".to_string());
        let filter = CurateFilter::new(client, PresetConfig::reasoning_math());

        assert!(filter.pre_filter_sanity("").is_err());
        assert!(filter.pre_filter_sanity("   \n\t ").is_err());
        assert!(
            filter
                .pre_filter_sanity(
                    "=========================================================================="
                )
                .is_err()
        );
        assert!(
            filter
                .pre_filter_sanity("Valid mathematical reasoning step: Let x = 5.")
                .is_ok()
        );
    }

    #[test]
    fn test_truncate_char_boundary_and_blank_strip() {
        let client = JevClient::new("dummy".to_string());
        let filter = CurateFilter::new(client, PresetConfig::reasoning_math());

        let padded = "\n\n  Valid math content here with more text to pass length.  \n\n";
        let out = filter.pre_filter_sanity(padded).unwrap();
        assert!(!out.contains("\n\n"));
        assert!(out.starts_with("  Valid"));

        let big = "é".repeat(40_000);
        let res = filter.pre_filter_sanity_ex(&big).unwrap();
        assert!(res.truncated);
        assert!(res.text.len() <= 32_000);
        assert!(std::str::from_utf8(res.text.as_bytes()).is_ok());

        let small_res = filter
            .pre_filter_sanity_ex("Valid math content here.")
            .unwrap();
        assert!(!small_res.truncated);
    }

    #[test]
    fn test_pre_filter_unicode_hindi_cjk_arabic_and_math() {
        let client = JevClient::new("dummy".to_string());
        let filter = CurateFilter::new(client, PresetConfig::reasoning_math());

        // Short multi-byte Hindi string (< 10 Unicode chars despite 18 UTF-8 bytes) must fail
        assert!(filter.pre_filter_sanity("नमस्ते").is_err());

        // Valid long Hindi text with virama and matras (> 100 chars) must pass
        let hindi = "क्वांटम यांत्रिकी में तरंग फलन का उपयोग किसी कण की अवस्था का पूर्ण वर्णन करने के लिए किया जाता है। यह समीकरण गणितीय रूप से सटीक है।";
        assert!(hindi.chars().count() > 100);
        assert!(filter.pre_filter_sanity(hindi).is_ok());

        // Valid long CJK text (> 100 chars) must pass
        let cjk = "这是一个严谨的数学证明：假设存在正整数集合中的最小反例，根据良序原理我们可以构造一个更小的正整数满足同样条件，从而产生矛盾。因此原命题对所有自然数成立。".repeat(2);
        assert!(cjk.chars().count() > 100);
        assert!(filter.pre_filter_sanity(&cjk).is_ok());

        // Valid long Arabic text with diacritics (> 100 chars) must pass
        let arabic = "هَذَا بُرْهَانٌ رِيَاضِيٌّ دَقِيقٌ يُثْبِتُ أَنَّ مَجْمُوعَ زَوَايَا الْمُثَلَّثِ يُسَاوِي مِائَةً وَثَمَانِينَ دَرَجَةً فِي الْهَنْدَسَةِ الْإِقْلِيدِيَّةِ.";
        assert!(arabic.chars().count() > 100);
        assert!(filter.pre_filter_sanity(arabic).is_ok());

        // Pure Unicode math expressions (> 10 chars and > 100 chars) must pass
        assert!(filter.pre_filter_sanity("∀∃∑∫ ∀∃∑∫ ∀∃").is_ok());
        let long_math = "∀∃∑∫∈∉⊆⊇⇒⇔ ".repeat(15);
        assert!(long_math.chars().count() > 100);
        assert!(filter.pre_filter_sanity(&long_math).is_ok());

        // Box-drawing flood must still be rejected
        let box_flood = "─".repeat(120);
        assert!(filter.pre_filter_sanity(&box_flood).is_err());
    }

    #[test]
    fn test_secret_scan_patterns_and_false_positives() {
        // TypeSafe, HuggingFace, GitHub PAT, GitLab PAT, OpenAI sk-
        assert!(CurateFilter::secret_scan("key=ts_abcdefghijklmnop").is_some());
        assert!(CurateFilter::secret_scan("token: hf_1234567890abcdef").is_some());
        assert!(CurateFilter::secret_scan("github_pat_11AAAAAAA0123456789").is_some());
        assert!(CurateFilter::secret_scan("glpat-abcdefghij123456").is_some());
        assert!(CurateFilter::secret_scan("sk-proj-abcdefghijklmnop").is_some());

        // Short tokens and snake_case identifiers must NOT false-positive
        assert!(CurateFilter::secret_scan("ts_short").is_none());
        assert!(CurateFilter::secret_scan("get_ts_configuration_value_from_env").is_none());
        assert!(CurateFilter::secret_scan("load_hf_dataset_from_cache").is_none());
        assert!(CurateFilter::secret_scan("task-1234567890123456").is_none());

        // PEM private key headers vs non-private PEM headers
        assert!(CurateFilter::secret_scan("-----BEGIN PRIVATE KEY-----\nMIIE...").is_some());
        assert!(CurateFilter::secret_scan("-----BEGIN RSA PRIVATE KEY-----\nMIIE...").is_some());
        assert!(
            CurateFilter::secret_scan("-----BEGIN OPENSSH PRIVATE KEY-----\nb3Bl...").is_some()
        );
        assert!(CurateFilter::secret_scan("-----BEGIN CERTIFICATE-----\nMIID...").is_none());
        assert!(CurateFilter::secret_scan("-----BEGIN PUBLIC KEY-----\nMFkw...").is_none());
        assert!(
            CurateFilter::secret_scan("-----BEGIN CERTIFICATE-----\nexample PRIVATE KEY-----")
                .is_none()
        );

        // AKIA exact 16 uppercase alphanumeric vs prose / malformed false positives
        assert!(CurateFilter::secret_scan("aws=AKIAIOSFODNN7EXAMPLE").is_some());
        assert!(CurateFilter::secret_scan("AKIA1234567890ABCDEF").is_some());
        assert!(CurateFilter::secret_scan("The AKIA standard in prose is harmless.").is_none());
        assert!(CurateFilter::secret_scan("AKIASHORT123").is_none());
        assert!(CurateFilter::secret_scan("AKIA1234567890abcdef").is_none());
        assert!(CurateFilter::secret_scan("MYAKIA1234567890ABCDEF").is_none());
        assert!(CurateFilter::secret_scan("AKIA1234567890ABCDEFG").is_none());
    }

    #[test]
    fn test_evaluate_dry_run_outcomes() {
        let client = JevClient::new("dummy".to_string());
        let filter = CurateFilter::new(client, PresetConfig::reasoning_math());

        let clean =
            filter.evaluate_dry_run("Valid mathematical derivation: x^2 + 2x + 1 = (x+1)^2.");
        assert!(clean.passed);
        assert_eq!(clean.outcome, RowOutcome::Keep);
        assert!(!clean.truncated);
        assert!(!clean.is_fatal_error);

        let huge = "a".repeat(35_000);
        let trunc = filter.evaluate_dry_run(&huge);
        assert!(trunc.passed);
        assert_eq!(trunc.outcome, RowOutcome::Keep);
        assert!(trunc.truncated);

        let secret = filter.evaluate_dry_run("Leak: hf_1234567890abcdefghij");
        assert!(!secret.passed);
        assert_eq!(secret.outcome, RowOutcome::Reject);
        assert!(secret.rejection_reasons[0].contains("Secret scan"));

        let bad_sanity = filter.evaluate_dry_run("short");
        assert!(!bad_sanity.passed);
        assert_eq!(bad_sanity.outcome, RowOutcome::Reject);
        assert!(bad_sanity.rejection_reasons[0].contains("Host sanity failure"));
    }

    #[test]
    fn test_curate_verdict_serde_backwards_compat() {
        let legacy_json = r#"{
            "passed": false,
            "rejection_reasons": ["too short"],
            "scores": {"depth": 1.0},
            "nouls": {"circular": 0.9},
            "input_tokens": 42
        }"#;
        let v: CurateVerdict = serde_json::from_str(legacy_json).unwrap();
        assert!(!v.passed);
        assert_eq!(v.input_tokens, 42);
        assert_eq!(v.output_tokens, 0);
        assert!(!v.truncated);
        assert_eq!(v.outcome, RowOutcome::Reject);
        assert!(!v.is_fatal_error);
        assert!(v.choices.is_empty());
        assert!(v.probabilities.is_empty());
    }

    fn policy_any_preset_with_empty_choice() -> PresetConfig {
        use crate::presets::JevQuestionConfig;
        let mut questions = HashMap::new();
        questions.insert(
            "q_noul".to_string(),
            JevQuestionConfig {
                question_type: "noul".to_string(),
                instructions: "Is bad?".to_string(),
                criteria: None,
            },
        );
        questions.insert(
            "q_score".to_string(),
            JevQuestionConfig {
                question_type: "score".to_string(),
                instructions: "Rate quality".to_string(),
                criteria: Some(serde_json::json!(["bad", "ok", "good"])),
            },
        );
        questions.insert(
            "q_choice".to_string(),
            JevQuestionConfig {
                question_type: "choice".to_string(),
                instructions: "Classify domain".to_string(),
                criteria: Some(serde_json::json!({"math": "math", "code": "code"})),
            },
        );
        let mut reject_nouls = HashMap::new();
        reject_nouls.insert("q_noul".to_string(), 0.7);
        let mut min_scores = HashMap::new();
        min_scores.insert("q_score".to_string(), 2.0);
        let mut allowed_choices = HashMap::new();
        allowed_choices.insert("q_choice".to_string(), Vec::new()); // empty = wildcard

        PresetConfig {
            name: "any-test".to_string(),
            description: "test".to_string(),
            questions,
            min_scores,
            reject_nouls,
            min_confidence: 0.5,
            allowed_choices,
            policy: "any".to_string(),
        }
    }

    #[tokio::test]
    async fn test_policy_any_empty_allowed_choices_and_confidence() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mock_server = MockServer::start().await;

        // Case 1: Both active gates fail (q_noul >= 0.7, q_score < 2.0), q_choice has empty allowed_choices.
        // Old buggy code saw rejection_reasons.len() (2) < total_gates (3) and falsely passed!
        let both_fail = serde_json::json!({
            "answers": {
                "q_noul": { "noul": 0.90 },
                "q_score": { "score": 1.0, "confidence": 0.95 },
                "q_choice": {
                    "choice": "math",
                    "confidence": 0.92,
                    "probabilities": { "math": 0.92, "code": 0.08 }
                }
            },
            "usage": { "input_tokens": 120, "output_tokens": 17 }
        });

        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&both_fail))
            .mount(&mock_server)
            .await;

        let client = JevClient::new("k".to_string())
            .with_endpoint(format!("{}/v1/systemone", mock_server.uri()))
            .unwrap();
        let filter = CurateFilter::new(client, policy_any_preset_with_empty_choice());

        let v1 = filter
            .evaluate_record("Sample mathematical proof step with enough length.")
            .await
            .unwrap();
        assert!(
            !v1.passed,
            "All active gates failed; empty allowed_choices must not rescue"
        );
        assert_eq!(v1.outcome, RowOutcome::Reject);
        assert_eq!(v1.rejection_reasons.len(), 2);
        assert_eq!(v1.choices.get("q_choice").map(String::as_str), Some("math"));
        assert_eq!(v1.probabilities["q_choice"]["math"], 0.92);
        assert_eq!(v1.input_tokens, 120);
        assert_eq!(v1.output_tokens, 17);

        // Case 2: One active gate passes (q_score = 2.5 >= 2.0), confidence ok -> policy "any" keeps
        mock_server.reset().await;
        let one_pass = serde_json::json!({
            "answers": {
                "q_noul": { "noul": 0.90 },
                "q_score": { "score": 2.5, "confidence": 0.90 },
                "q_choice": { "choice": "code", "confidence": 0.85 }
            }
        });
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&one_pass))
            .mount(&mock_server)
            .await;

        let v2 = filter
            .evaluate_record("Sample mathematical proof step with enough length.")
            .await
            .unwrap();
        assert!(v2.passed);
        assert_eq!(v2.outcome, RowOutcome::Keep);
        assert!(v2.rejection_reasons.is_empty());

        // Case 3: One gate passes, but confidence fails -> fail-closed even under policy "any"
        mock_server.reset().await;
        let low_conf = serde_json::json!({
            "answers": {
                "q_noul": { "noul": 0.10 },
                "q_score": { "score": 2.5, "confidence": 0.90 },
                "q_choice": { "choice": "code", "confidence": 0.20 }
            }
        });
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&low_conf))
            .mount(&mock_server)
            .await;

        let v3 = filter
            .evaluate_record("Sample mathematical proof step with enough length.")
            .await
            .unwrap();
        assert!(!v3.passed);
        assert_eq!(v3.outcome, RowOutcome::Reject);
        assert!(
            v3.rejection_reasons
                .iter()
                .any(|r| r.contains("confidence 0.20"))
        );
    }

    #[tokio::test]
    async fn test_fatal_vs_transient_jev_errors() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(401).set_body_string("invalid key"))
            .mount(&mock_server)
            .await;

        let client = JevClient::new("bad".to_string())
            .with_endpoint(format!("{}/v1/systemone", mock_server.uri()))
            .unwrap();
        let filter = CurateFilter::new(client, PresetConfig::reasoning_math());

        let v_fatal = filter
            .evaluate_record("Valid mathematical reasoning step: Let x = 5.")
            .await
            .unwrap();
        assert!(!v_fatal.passed);
        assert_eq!(v_fatal.outcome, RowOutcome::Error);
        assert!(v_fatal.is_fatal_error);

        mock_server.reset().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after-ms", "1"))
            .mount(&mock_server)
            .await;

        let v_nonfatal = filter
            .evaluate_record("Valid mathematical reasoning step: Let x = 5.")
            .await
            .unwrap();
        assert!(!v_nonfatal.passed);
        assert_eq!(v_nonfatal.outcome, RowOutcome::Error);
        assert!(!v_nonfatal.is_fatal_error);
    }
}
