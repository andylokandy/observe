// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::VecDeque;

use observe::Baggage;
use observe::Level;
use observe::Resource;
use observe::Timestamp;

const PRIORITY_LEVELS: usize = 4;

pub(crate) struct QueuedEvent {
    pub seq: u64,
    pub queue_bytes: usize,
    pub ts: Timestamp,
    pub level: Level,
    pub resource: Resource,
    pub baggage: Baggage,
    pub frame: Vec<u8>,
}

pub(crate) struct IncomingRecord {
    pub seq: u64,
    pub priority: usize,
    pub queue_bytes: usize,
    pub ts: Timestamp,
    pub level: Level,
    pub resource: Resource,
    pub baggage: Baggage,
    pub frame: Vec<u8>,
}

/// Four severity priority lanes (`Error > Warn > Info > Debug`):
/// - `3`: [`Level::Error`]
/// - `2`: [`Level::Warn`]
/// - `1`: [`Level::Info`]
/// - `0`: [`Level::Debug`]
pub(crate) const fn level_priority(level: Level) -> usize {
    match level {
        Level::Debug => 0,
        Level::Info => 1,
        Level::Warn => 2,
        Level::Error => 3,
    }
}

pub(crate) struct EventQueue {
    lanes: [VecDeque<QueuedEvent>; PRIORITY_LEVELS],
    max_events: usize,
    max_bytes: usize,
    len: usize,
    bytes: usize,
    frame_bytes: usize,
    bytes_by_priority: [usize; PRIORITY_LEVELS],
}

impl EventQueue {
    pub(crate) fn new(max_events: usize, max_bytes: usize) -> Self {
        Self {
            lanes: std::array::from_fn(|_| VecDeque::new()),
            max_events,
            max_bytes,
            len: 0,
            bytes: 0,
            frame_bytes: 0,
            bytes_by_priority: [0; PRIORITY_LEVELS],
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn estimated_batch_bytes(&self) -> usize {
        self.frame_bytes.saturating_add(256)
    }

    /// Returns the lowest priority (`0..=4`) that could still be admitted (after evicting lower
    /// lanes) for a record of at least `min_entry_bytes`.
    ///
    /// Any incoming event with `priority < reject_below_priority(min_entry_bytes)` is guaranteed
    /// to be rejected without capturing its frame first.
    pub(crate) fn reject_below_priority(&self, min_entry_bytes: usize) -> u8 {
        for p in 0..PRIORITY_LEVELS {
            if self.can_fit_after_evicting(p, min_entry_bytes) {
                return p as u8;
            }
        }
        PRIORITY_LEVELS as u8
    }

    pub(crate) fn take_all(&mut self) -> (usize, [VecDeque<QueuedEvent>; PRIORITY_LEVELS]) {
        let count = self.len;
        self.len = 0;
        self.bytes = 0;
        self.frame_bytes = 0;
        self.bytes_by_priority = [0; PRIORITY_LEVELS];
        (count, std::mem::take(&mut self.lanes))
    }

    pub(crate) fn push(
        &mut self,
        incoming: IncomingRecord,
        evicted_out: &mut Vec<QueuedEvent>,
    ) -> (Result<(), QueuedEvent>, u64) {
        let prio = incoming.priority.min(PRIORITY_LEVELS - 1);
        let entry = QueuedEvent {
            seq: incoming.seq,
            queue_bytes: incoming.queue_bytes,
            ts: incoming.ts,
            level: incoming.level,
            resource: incoming.resource,
            baggage: incoming.baggage,
            frame: incoming.frame,
        };
        if entry.queue_bytes > self.max_bytes
            || !self.can_fit_after_evicting(prio, entry.queue_bytes)
        {
            return (Err(entry), 1);
        }
        let mut evicted = 0u64;
        while self.len >= self.max_events
            || self.bytes.saturating_add(entry.queue_bytes) > self.max_bytes
        {
            if let Some(removed) = self.evict_oldest_lower(prio) {
                evicted_out.push(removed);
                evicted += 1;
            } else {
                return (Err(entry), evicted + 1);
            }
        }
        self.len += 1;
        self.bytes = self.bytes.saturating_add(entry.queue_bytes);
        self.frame_bytes = self.frame_bytes.saturating_add(entry.frame.len());
        self.bytes_by_priority[prio] =
            self.bytes_by_priority[prio].saturating_add(entry.queue_bytes);
        self.lanes[prio].push_back(entry);
        (Ok(()), evicted)
    }

    fn can_fit_after_evicting(&self, incoming_priority: usize, payload_len: usize) -> bool {
        if self.len < self.max_events && self.bytes.saturating_add(payload_len) <= self.max_bytes {
            return true;
        }
        let mut lower_events = 0usize;
        let mut lower_bytes = 0usize;
        for p in 0..incoming_priority {
            lower_events += self.lanes[p].len();
            lower_bytes += self.bytes_by_priority[p];
        }
        let kept_events = self.len - lower_events;
        let kept_bytes = self.bytes - lower_bytes;
        kept_events < self.max_events && kept_bytes.saturating_add(payload_len) <= self.max_bytes
    }

    fn evict_oldest_lower(&mut self, incoming_priority: usize) -> Option<QueuedEvent> {
        for p in 0..incoming_priority {
            if let Some(removed) = self.lanes[p].pop_front() {
                let len = removed.queue_bytes;
                self.len -= 1;
                self.bytes -= len;
                self.frame_bytes -= removed.frame.len();
                self.bytes_by_priority[p] -= len;
                return Some(removed);
            }
        }
        None
    }

    fn oldest_lane(&self) -> Option<usize> {
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(p, lane)| lane.front().map(|e| (p, e.seq)))
            .min_by_key(|&(_, seq)| seq)
            .map(|(p, _)| p)
    }

    pub(crate) fn front(&self) -> Option<&QueuedEvent> {
        let lane = self.oldest_lane()?;
        self.lanes[lane].front()
    }

    pub(crate) fn pop_front(&mut self) -> Option<QueuedEvent> {
        let lane = self.oldest_lane()?;
        let entry = self.lanes[lane].pop_front()?;
        let len = entry.queue_bytes;
        self.len -= 1;
        self.bytes -= len;
        self.frame_bytes -= entry.frame.len();
        self.bytes_by_priority[lane] -= len;
        Some(entry)
    }

    pub(crate) fn pop_batch(&mut self, max_events: usize, max_bytes: usize) -> Vec<QueuedEvent> {
        let mut entries = Vec::with_capacity(self.len.min(max_events));
        let mut est_batch_bytes = 256usize;
        while entries.len() < max_events
            && let Some(next_frame) = self.front().map(|e| e.frame.len())
        {
            if !entries.is_empty() && est_batch_bytes.saturating_add(next_frame) > max_bytes {
                break;
            }
            let entry = self.pop_front().expect("checked front above");
            est_batch_bytes = est_batch_bytes.saturating_add(entry.frame.len());
            entries.push(entry);
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy(seq: u64, level: Level, tag: &'static [u8]) -> IncomingRecord {
        IncomingRecord {
            seq,
            priority: level_priority(level),
            queue_bytes: tag.len(),
            ts: Timestamp::UNIX_EPOCH,
            level,
            resource: Resource::new(),
            baggage: Baggage::new(),
            frame: tag.to_vec(),
        }
    }

    #[test]
    fn test_four_lane_priority_eviction_fifo_order_and_fast_reject_threshold() {
        assert_eq!(level_priority(Level::Debug), 0);
        assert_eq!(level_priority(Level::Info), 1);
        assert_eq!(level_priority(Level::Warn), 2);
        assert_eq!(level_priority(Level::Error), 3);

        let mut queue = EventQueue::new(3, 1024);
        let mut evicted = Vec::new();
        assert_eq!(queue.reject_below_priority(1), 0);

        assert!(
            queue
                .push(dummy(1, Level::Info, b"info-1"), &mut evicted)
                .0
                .is_ok()
        );
        assert!(
            queue
                .push(dummy(2, Level::Warn, b"warn-1"), &mut evicted)
                .0
                .is_ok()
        );
        assert!(
            queue
                .push(dummy(3, Level::Debug, b"debug-1"), &mut evicted)
                .0
                .is_ok()
        );
        assert_eq!(queue.reject_below_priority(1), 1);

        let (res, dropped) = queue.push(dummy(4, Level::Info, b"info-2"), &mut evicted);
        assert!(res.is_ok());
        assert_eq!(dropped, 1);
        assert_eq!(evicted.pop().unwrap().frame, b"debug-1");
        assert_eq!(queue.reject_below_priority(1), 2);
        assert!(
            queue
                .push(dummy(5, Level::Info, b"info-drop"), &mut evicted)
                .0
                .is_err()
        );

        let (res, dropped) = queue.push(dummy(6, Level::Error, b"err-1"), &mut evicted);
        assert!(res.is_ok());
        assert_eq!(dropped, 1);
        assert_eq!(evicted.pop().unwrap().frame, b"info-1");
        assert_eq!(queue.reject_below_priority(1), 2);

        let (res, dropped) = queue.push(dummy(7, Level::Error, b"err-2"), &mut evicted);
        assert!(res.is_ok());
        assert_eq!(dropped, 1);
        assert_eq!(evicted.pop().unwrap().frame, b"info-2");
        assert_eq!(queue.reject_below_priority(1), 3);

        let (res, dropped) = queue.push(dummy(8, Level::Error, b"err-3"), &mut evicted);
        assert!(res.is_ok());
        assert_eq!(dropped, 1);
        assert_eq!(evicted.pop().unwrap().frame, b"warn-1");
        assert_eq!(queue.reject_below_priority(1), 4);
        assert!(
            queue
                .push(dummy(9, Level::Error, b"err-drop"), &mut evicted)
                .0
                .is_err()
        );

        let drained: Vec<Vec<u8>> =
            std::iter::from_fn(|| queue.pop_front().map(|e| e.frame)).collect();
        assert_eq!(
            drained,
            vec![b"err-1".to_vec(), b"err-2".to_vec(), b"err-3".to_vec()]
        );
        assert_eq!(queue.reject_below_priority(1), 0);
    }
}
