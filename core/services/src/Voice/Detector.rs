//! Utterances in microphone audio, found by their energy against the room's
//! noise floor, and the sentences of a streaming reply.
use std::collections::VecDeque;

/// Samples in one analysis frame: 20 ms at 16 kHz.
const FrameSamples: usize = 320;
const FrameBytes: usize = FrameSamples * 2;
/// Frames above the threshold that start speech, and below it that end speech.
const StartFrames: u32 = 3;
const EndFrames: u32 = 35;
/// Audio kept from before speech started, so its first syllable is not lost.
const PrerollFrames: usize = 10;
/// Utterances with fewer voiced frames are noise.
const ShortestVoiced: u32 = 15;
const QuietestThreshold: f64 = 300.0;

#[derive(Debug, PartialEq)]
pub(crate) enum Signal {
    Started,
    /// An utterance: signed 16-bit little-endian mono PCM.
    Ended(Vec<u8>),
    /// Speech started and stopped too briefly to be an utterance.
    Dropped,
}

pub(crate) struct Detector {
    Noise: f64,
    Speaking: bool,
    Voiced: u32,
    Run: u32,
    Silent: u32,
    Pending: Vec<u8>,
    Preroll: VecDeque<Vec<u8>>,
    Utterance: Vec<u8>,
    Longest: usize,
}

impl Detector {
    pub(crate) fn New(SampleRate: u64, LongestSeconds: u64) -> Self {
        Self {
            Noise: 100.0,
            Speaking: false,
            Voiced: 0,
            Run: 0,
            Silent: 0,
            Pending: vec![],
            Preroll: VecDeque::new(),
            Utterance: vec![],
            Longest: (SampleRate * LongestSeconds * 2) as usize,
        }
    }
    fn Energy(Frame: &[u8]) -> f64 {
        let Sum: f64 = Frame
            .as_chunks::<2>()
            .0
            .iter()
            .map(|Pair| f64::from(i16::from_le_bytes(*Pair)).powi(2))
            .sum();
        (Sum / FrameSamples as f64).sqrt()
    }
    /// Feeds audio and returns what it started or ended.
    pub(crate) fn Push(&mut self, Pcm: &[u8]) -> Vec<Signal> {
        self.Pending.extend_from_slice(Pcm);
        let mut Signals = vec![];
        let Whole = self.Pending.len() / FrameBytes * FrameBytes;
        let Frames: Vec<Vec<u8>> = self
            .Pending
            .drain(..Whole)
            .collect::<Vec<u8>>()
            .as_chunks::<FrameBytes>()
            .0
            .iter()
            .map(|Frame| Frame.to_vec())
            .collect();
        for Frame in Frames {
            if let Some(Signal) = self.Frame(Frame) {
                Signals.push(Signal);
            }
        }
        Signals
    }
    fn Frame(&mut self, Frame: Vec<u8>) -> Option<Signal> {
        let Energy = Self::Energy(&Frame);
        let Loud = Energy > (self.Noise * 3.0).max(QuietestThreshold);
        if !self.Speaking {
            if Loud {
                self.Run += 1;
            } else {
                self.Run = 0;
                self.Noise = self.Noise * 0.95 + Energy * 0.05;
            }
            self.Preroll.push_back(Frame);
            if self.Preroll.len() > PrerollFrames {
                self.Preroll.pop_front();
            }
            if self.Run < StartFrames {
                return None;
            }
            self.Speaking = true;
            self.Voiced = self.Run;
            self.Silent = 0;
            self.Utterance = self.Preroll.drain(..).flatten().collect();
            return Some(Signal::Started);
        }
        self.Utterance.extend_from_slice(&Frame);
        if Loud {
            self.Voiced += 1;
            self.Silent = 0;
        } else {
            self.Silent += 1;
        }
        if self.Silent < EndFrames && self.Utterance.len() < self.Longest {
            return None;
        }
        self.Speaking = false;
        self.Run = 0;
        let Utterance = std::mem::take(&mut self.Utterance);
        Some(if self.Voiced >= ShortestVoiced {
            Signal::Ended(Utterance)
        } else {
            Signal::Dropped
        })
    }
}

/// Splits streaming text into sentences for speech; markup the reader would
/// otherwise speak aloud is removed.
#[derive(Default)]
pub(crate) struct Sentences {
    Pending: String,
}

/// A sentence shorter than this waits for the next one.
const ShortestSentence: usize = 8;
/// A sentence longer than this is cut at its last pause.
const LongestSentence: usize = 240;

impl Sentences {
    pub(crate) fn Push(&mut self, Text: &str) -> Vec<String> {
        self.Pending.push_str(Text);
        let mut Out = vec![];
        loop {
            let Characters: Vec<(usize, char)> = self.Pending.char_indices().collect();
            let mut End = None;
            for (Index, (At, Character)) in Characters.iter().enumerate() {
                let Next = Characters.get(Index + 1).map(|(_, Next)| *Next);
                let Final = match Character {
                    '。' | '！' | '？' | '；' | '\n' => true,
                    '.' | '!' | '?' | ';' => Next.is_some_and(char::is_whitespace),
                    _ => false,
                };
                if Final && Index + 1 >= ShortestSentence {
                    End = Some(At + Character.len_utf8());
                    break;
                }
                if Index + 1 >= LongestSentence && matches!(Character, '，' | ',' | '、' | ' ') {
                    End = Some(At + Character.len_utf8());
                    break;
                }
            }
            let Some(End) = End else { break };
            let Sentence: String = self.Pending.drain(..End).collect();
            if let Some(Spoken) = Spoken(&Sentence) {
                Out.push(Spoken);
            }
        }
        Out
    }
    /// What remains when the reply ends.
    pub(crate) fn Finish(&mut self) -> Option<String> {
        Spoken(&std::mem::take(&mut self.Pending))
    }
}

/// The text of a sentence as it should be read aloud.
fn Spoken(Sentence: &str) -> Option<String> {
    let mut Text = String::with_capacity(Sentence.len());
    let mut Characters = Sentence.chars().peekable();
    while let Some(Character) = Characters.next() {
        match Character {
            '*' | '#' | '`' | '_' | '>' | '|' => {}
            // A link reads as its words.
            ']' if Characters.peek() == Some(&'(') => {
                for Skipped in Characters.by_ref() {
                    if Skipped == ')' {
                        break;
                    }
                }
            }
            '[' => {}
            Character => Text.push(Character),
        }
    }
    let Text = Text.trim();
    let Speakable = Text.chars().any(char::is_alphanumeric);
    Speakable.then(|| Text.to_owned())
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Tone(Frames: usize, Amplitude: i16) -> Vec<u8> {
        (0..Frames * FrameSamples)
            .flat_map(|Index| {
                (if Index % 2 == 0 {
                    Amplitude
                } else {
                    -Amplitude
                })
                .to_le_bytes()
            })
            .collect()
    }

    #[test]
    fn SpeechBetweenSilencesIsOneUtterance() {
        let mut Detector = Detector::New(16_000, 60);
        assert!(Detector.Push(&Tone(20, 10)).is_empty());
        let Started = Detector.Push(&Tone(40, 4000));
        assert_eq!(Started, vec![Signal::Started]);
        let Ended = Detector.Push(&Tone(40, 10));
        match &Ended[..] {
            [Signal::Ended(Utterance)] => assert!(Utterance.len() >= 40 * FrameBytes),
            Other => panic!("{Other:?}"),
        }
    }

    #[test]
    fn AClickIsDropped() {
        let mut Detector = Detector::New(16_000, 60);
        Detector.Push(&Tone(20, 10));
        assert_eq!(Detector.Push(&Tone(4, 4000)), vec![Signal::Started]);
        assert_eq!(Detector.Push(&Tone(40, 10)), vec![Signal::Dropped]);
    }

    #[test]
    fn SentencesEndAtTheirMarksAndLoseMarkup() {
        let mut Sentences = Sentences::default();
        assert!(Sentences.Push("**Hello** there").is_empty());
        assert_eq!(
            Sentences.Push(", friend. Version 1.5 is"),
            vec!["Hello there, friend."]
        );
        assert_eq!(
            Sentences.Push(" out。下一句话很长吗？是"),
            vec!["Version 1.5 is out。", "下一句话很长吗？"]
        );
        assert_eq!(Sentences.Finish().as_deref(), Some("是"));
        assert_eq!(
            Spoken("See [the docs](http://x) now"),
            Some("See the docs now".into())
        );
        assert_eq!(Spoken("```"), None);
    }
}
