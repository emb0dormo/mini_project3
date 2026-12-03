//! A small executable protocol model, not the storage implementation.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    String(&'static str),
    List(Vec<&'static str>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Image {
    sequence: u64,
    value: Value,
}

#[derive(Clone, Copy)]
enum Write {
    Set(&'static str, &'static str),
    Push(&'static str, &'static str),
    PushLeft(&'static str, &'static str),
}

impl Write {
    fn key(self) -> &'static str {
        match self {
            Self::Set(key, _) | Self::Push(key, _) | Self::PushLeft(key, _) => key,
        }
    }

    fn apply(self, data: &mut BTreeMap<&'static str, Image>, sequence: u64) {
        match self {
            Self::Set(key, value) => {
                data.insert(
                    key,
                    Image {
                        sequence,
                        value: Value::String(value),
                    },
                );
            }
            Self::Push(key, value) | Self::PushLeft(key, value) => {
                let entry = data.entry(key).or_insert_with(|| Image {
                    sequence: 0,
                    value: Value::List(Vec::new()),
                });
                let Value::List(items) = &mut entry.value else {
                    panic!("test pushes only to lists");
                };
                if matches!(self, Self::PushLeft(_, _)) {
                    items.insert(0, value);
                } else {
                    items.push(value);
                }
                entry.sequence = sequence;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Owner {
    Source,
    Frozen,
    Retired,
    Destination,
}

struct Migration {
    owner: Owner,
    source: BTreeMap<&'static str, Image>,
    destination: BTreeMap<&'static str, Image>,
    baseline_keys: Vec<&'static str>,
    journal: Vec<(&'static str, Image)>,
    next_sequence: u64,
    unrelated: usize,
}

impl Migration {
    fn prepare() -> Self {
        let source = BTreeMap::from([
            (
                "string",
                Image {
                    sequence: 0,
                    value: Value::String("old"),
                },
            ),
            (
                "list",
                Image {
                    sequence: 0,
                    value: Value::List(vec!["base"]),
                },
            ),
        ]);
        Self {
            baseline_keys: source.keys().copied().collect(),
            owner: Owner::Source,
            source,
            destination: BTreeMap::new(),
            journal: Vec::new(),
            next_sequence: 0,
            unrelated: 0,
        }
    }

    fn source_write(&mut self, write: Write) -> bool {
        if self.owner != Owner::Source {
            return false;
        }
        self.next_sequence += 1;
        write.apply(&mut self.source, self.next_sequence);
        self.journal
            .push((write.key(), self.source[write.key()].clone()));
        true
    }

    fn destination_write(&mut self, write: Write) -> bool {
        if self.owner != Owner::Destination {
            return false;
        }
        self.next_sequence += 1;
        write.apply(&mut self.destination, self.next_sequence);
        true
    }

    fn baseline_images(&self) -> Vec<(&'static str, Image)> {
        self.baseline_keys
            .iter()
            .map(|key| (*key, self.source[key].clone()))
            .collect()
    }

    fn install(&mut self, images: &[(&'static str, Image)]) {
        assert!(self.owner != Owner::Destination);
        for (key, image) in images {
            match self.destination.get(key) {
                Some(current) if current.sequence == image.sequence => {
                    assert_eq!(current, image);
                }
                Some(current) if current.sequence > image.sequence => {}
                _ => {
                    self.destination.insert(key, image.clone());
                }
            }
        }
    }
}

#[test]
fn versioned_copy_preserves_writes_across_handoff_schedules() {
    let writes = [
        Write::Set("string", "new"),
        Write::Push("list", "right"),
        Write::PushLeft("list", "left"),
        Write::Push("created-after-prepare", "item"),
    ];

    // Four phases per write, in both snapshot/journal delivery orders.
    for schedule in 0..4_usize.pow(writes.len() as u32) {
        for journal_first in [false, true] {
            let mut migration = Migration::prepare();
            let phases: Vec<_> = (0..writes.len())
                .map(|index| (schedule / 4_usize.pow(index as u32)) % 4)
                .collect();
            for (write, phase) in writes.iter().zip(&phases) {
                if *phase == 0 {
                    assert!(migration.source_write(*write));
                }
            }
            let baseline = migration.baseline_images();
            for (write, phase) in writes.iter().zip(&phases) {
                if *phase == 1 {
                    assert!(migration.source_write(*write));
                }
            }
            let journal = migration.journal.clone();
            if journal_first {
                migration.install(&journal);
                migration.install(&baseline);
            } else {
                migration.install(&baseline);
                migration.install(&journal);
            }
            for (write, phase) in writes.iter().zip(&phases) {
                if *phase == 2 {
                    assert!(migration.source_write(*write));
                }
            }

            migration.owner = Owner::Frozen;
            migration.unrelated += 1;
            let pending: Vec<_> = writes
                .iter()
                .zip(&phases)
                .filter_map(|(write, phase)| (*phase == 3).then_some(*write))
                .collect();
            for write in &pending {
                assert!(!migration.source_write(*write));
                assert!(!migration.destination_write(*write));
            }
            let final_journal = migration.journal.clone();
            migration.install(&final_journal);
            migration.install(&final_journal);
            let expected_at_freeze = migration.source.clone();
            assert_eq!(migration.destination, expected_at_freeze);

            migration.owner = Owner::Retired;
            assert!(!migration.source_write(Write::Set("string", "late")));
            assert!(!migration.destination_write(Write::Set("string", "early")));
            migration.owner = Owner::Destination;
            assert!(!migration.source_write(Write::Set("string", "stale")));
            for write in pending {
                assert!(migration.destination_write(write));
            }

            let mut expected = expected_at_freeze;
            let mut sequence = migration.next_sequence;
            for (write, phase) in writes.iter().zip(&phases) {
                if *phase == 3 {
                    sequence += 1;
                    write.apply(&mut expected, sequence);
                }
            }
            let values = |data: &BTreeMap<&'static str, Image>| {
                data.iter()
                    .map(|(key, image)| (*key, image.value.clone()))
                    .collect::<BTreeMap<_, _>>()
            };
            assert_eq!(
                values(&migration.destination),
                values(&expected),
                "schedule {schedule}, journal_first {journal_first}"
            );
            assert_eq!(migration.unrelated, 1);
        }
    }
}

#[test]
fn baseline_copy_alone_misses_later_writes_and_new_keys() {
    let mut migration = Migration::prepare();
    let baseline = migration.baseline_images();
    assert!(migration.source_write(Write::Push("list", "later")));
    assert!(migration.source_write(Write::Set("new-key", "value")));
    migration.install(&baseline);
    assert_ne!(migration.destination, migration.source);
    assert!(!migration.destination.contains_key("new-key"));
}
