use std::io::{self, BufReader, Read};

use sha2::{Digest, Sha256};

use super::{Catalog, Deserialize, Outcome, Problem, Serialize};
use crate::{Manifest, RESTORE_CHUNK_BYTES, RestoreSource};

#[derive(Deserialize, Serialize)]
pub(super) struct StagedRestore {
    pub(super) source: RestoreSource,
    pub(super) received: u64,
    pub(super) chunks: Vec<String>,
}

impl Catalog {
    fn restored_source(&self, source: &RestoreSource) -> Option<bool> {
        self.streams.get(&source.stream).map(|stream| {
            stream
                .checkpoints
                .latest()
                .is_some_and(|cut| cut.epoch == source.epoch && cut.sha256 == source.sha256)
        })
    }

    pub(super) fn begin_restore(&mut self, source: RestoreSource) -> Outcome<u64> {
        if let Some(matches) = self.restored_source(&source) {
            return matches.then_some(source.bytes).ok_or(Problem::Conflict);
        }
        if source.bytes == 0 {
            return Err(Problem::Invalid);
        }
        let staged = self
            .restores
            .entry(source.stream.clone())
            .or_insert_with(|| StagedRestore {
                source: source.clone(),
                received: 0,
                chunks: Vec::new(),
            });
        (staged.source == source)
            .then_some(staged.received)
            .ok_or(Problem::Conflict)
    }

    pub(super) fn append_restore(
        &mut self,
        source: RestoreSource,
        offset: u64,
        chunk: String,
    ) -> Outcome<()> {
        if chunk.is_empty() || chunk.len() > RESTORE_CHUNK_BYTES {
            return Err(Problem::Invalid);
        }
        let end = offset
            .checked_add(chunk.len() as u64)
            .filter(|end| *end <= source.bytes)
            .ok_or(Problem::Invalid)?;
        if let Some(matches) = self.restored_source(&source) {
            return matches.then_some(()).ok_or(Problem::Conflict);
        }
        let staged = self
            .restores
            .get_mut(&source.stream)
            .filter(|staged| staged.source == source)
            .ok_or(Problem::Conflict)?;
        if offset < staged.received {
            let mut start = 0;
            for recorded in &staged.chunks {
                if start == offset && recorded == &chunk {
                    return Ok(());
                }
                start += recorded.len() as u64;
                if start > offset {
                    break;
                }
            }
            return Err(Problem::Conflict);
        }
        if offset != staged.received {
            return Err(Problem::Conflict);
        }
        staged.chunks.push(chunk);
        staged.received = end;
        Ok(())
    }

    pub(super) fn finish_restore(&mut self, source: RestoreSource) -> Outcome<()> {
        if let Some(matches) = self.restored_source(&source) {
            return matches.then_some(()).ok_or(Problem::Conflict);
        }
        let staged = self.restores.get(&source.stream).ok_or(Problem::Conflict)?;
        if staged.source != source || staged.received != source.bytes {
            return Err(Problem::Conflict);
        }
        let staged = self
            .restores
            .remove(&source.stream)
            .expect("validated staged restore");
        let mut hash = Sha256::new();
        for chunk in &staged.chunks {
            hash.update(chunk.as_bytes());
        }
        if hash.finalize().as_slice() != source.sha256 {
            return Err(Problem::Invalid);
        }
        let manifest: Manifest = Manifest::read(|| {
            BufReader::new(Chunks {
                remaining: staged.chunks.iter(),
                current: &[],
            })
        })
        .map_err(|_| Problem::Invalid)?;
        if manifest.stream_id != source.stream || manifest.epoch != source.epoch {
            return Err(Problem::Invalid);
        }
        drop(staged);
        self.restore_stream(manifest, source.sha256)
    }
}

struct Chunks<'a> {
    remaining: std::slice::Iter<'a, String>,
    current: &'a [u8],
}

impl Read for Chunks<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.current.is_empty()
            && let Some(chunk) = self.remaining.next()
        {
            self.current = chunk.as_bytes();
        }
        self.current.read(output)
    }
}
