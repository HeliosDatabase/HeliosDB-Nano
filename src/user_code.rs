//! Where code that a user wrote starts to run inside a statement: a trigger function, a
//! function, a procedure.
//!
//! The engine runs some statements in a special way, and tells the code below them so in
//! thread locals: whom a statement is checked as, that it is on a partition on behalf of
//! its table, that a policy was applied already, that a row only moves. All of that is
//! about one statement of the engine's. The statements of a routine that fires on the way
//! are the user's own, on whatever table: they start with nothing of it, and the engine
//! finds everything as it was when the routine is done.

use std::cell::{Cell, RefCell};
use std::thread::LocalKey;

/// The value of a thread local is the default one until this drops.
#[must_use]
pub struct CellSetAside<T: Default + 'static>(&'static LocalKey<Cell<T>>, T);

impl<T: Default + 'static> CellSetAside<T> {
    pub(crate) fn of(key: &'static LocalKey<Cell<T>>) -> Self {
        Self(key, key.take())
    }
}

impl<T: Default + 'static> Drop for CellSetAside<T> {
    fn drop(&mut self) {
        self.0.set(std::mem::take(&mut self.1));
    }
}

/// [`CellSetAside`] for a `RefCell`.
#[must_use]
pub struct SetAside<T: Default + 'static>(&'static LocalKey<RefCell<T>>, T);

impl<T: Default + 'static> SetAside<T> {
    pub(crate) fn of(key: &'static LocalKey<RefCell<T>>) -> Self {
        Self(key, key.take())
    }
}

impl<T: Default + 'static> Drop for SetAside<T> {
    fn drop(&mut self) {
        self.0.set(std::mem::take(&mut self.1));
    }
}

/// While it lives, this thread runs a routine of the user.
#[must_use]
pub struct UserCode {
    _privileges: crate::privileges::access::SetAsideForUserCode,
    _policies: crate::rls::rewrite::SetAsideForUserCode,
    _partitions: crate::partition_exec::SetAsideForUserCode,
    _shared_keys: crate::partition_keys_exec::SetAsideForUserCode,
    _moves: crate::partition_move_exec::SetAsideForUserCode,
    _statement_end: crate::partition_end_exec::SetAsideForUserCode,
    _triggers: crate::trigger_runtime::SetAsideForUserCode,
    _rules: crate::inherits_rules_exec::SetAsideForUserCode,
}

impl UserCode {
    pub(crate) fn starts() -> Self {
        Self {
            _privileges: crate::privileges::access::set_aside_for_user_code(),
            _policies: crate::rls::rewrite::set_aside_for_user_code(),
            _partitions: crate::partition_exec::set_aside_for_user_code(),
            _shared_keys: crate::partition_keys_exec::set_aside_for_user_code(),
            _moves: crate::partition_move_exec::set_aside_for_user_code(),
            _statement_end: crate::partition_end_exec::set_aside_for_user_code(),
            _triggers: crate::trigger_runtime::set_aside_for_user_code(),
            _rules: crate::inherits_rules_exec::set_aside_for_user_code(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static FLAG: Cell<bool> = const { Cell::new(false) };
        static NAMES: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }

    #[test]
    fn what_was_set_aside_comes_back() {
        FLAG.set(true);
        NAMES.with_borrow_mut(|names| names.push(1));
        {
            let _flag = CellSetAside::of(&FLAG);
            let _names = SetAside::of(&NAMES);
            assert!(!FLAG.get());
            assert!(NAMES.with_borrow(Vec::is_empty));
            NAMES.with_borrow_mut(|names| names.push(2));
        }
        assert!(FLAG.get());
        assert_eq!(NAMES.with_borrow(Clone::clone), vec![1]);
    }
}
