// Copyright 2021 Datafuse Labs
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

//! An owner of the AST expressions that binding builds, such as those of a
//! named window, so that a `CoreExprArena` can lower them with the
//! expressions of the statement.
//!
//! The binders of a statement share one pool, each holding a handle to it. An
//! arena borrows a handle, so it can borrow both the statement and the pool
//! while the binder is borrowed mutably. A logical plan borrows nothing from
//! it.

use std::clone::Share;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use parking_lot::Mutex;

/// Expressions allocated with [`AstPool::alloc`], dropped with the pool.
///
/// An expression keeps its address until the pool is dropped, while others
/// are allocated. It is never moved or mutated, so a reference to it may be
/// held while the pool allocates more.
///
/// It is [`Share`]: a clone is another handle to the same pool, whose
/// expressions are dropped with the last handle.
///
/// Put only what must outlive its builder here: an expression lives as long
/// as the pool, which a statement keeps until it is bound.
#[derive(Clone, Default)]
pub struct AstPool {
    // Each expression is boxed so that it keeps its address when the vector
    // grows.
    #[allow(clippy::vec_box)]
    exprs: Arc<Mutex<Vec<Box<Expr>>>>,
}

impl Share for AstPool {}

impl AstPool {
    pub fn new() -> Self {
        Self::default()
    }

    /// Move `expr` into the pool and borrow it for as long as this handle.
    pub fn alloc(&self, expr: Expr) -> &Expr {
        let mut exprs = self.exprs.lock();
        exprs.push(Box::new(expr));
        // Borrowed only after the box is moved into the vector: moving a box
        // may invalidate the borrows of its value, while growing the vector
        // only copies the boxes.
        let expr: *const Expr = &**exprs.last().unwrap();
        // SAFETY: the box is dropped only with the last handle of the pool,
        // and the returned reference cannot outlive this one. Its value keeps its address when the
        // vector grows, and nothing mutates it or borrows it mutably.
        unsafe { &*expr }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::ast::Expr;
    use databend_common_ast::ast::Literal;

    use super::AstPool;

    fn literal(value: u64) -> Expr {
        Expr::Literal {
            span: None,
            value: Literal::UInt64(value),
        }
    }

    #[test]
    fn exprs_keep_their_address_while_the_pool_grows() {
        let pool = AstPool::new();
        let first = pool.alloc(literal(0));
        let address: *const Expr = first;
        let rest = (1..1024)
            .map(|i| pool.alloc(literal(i)))
            .collect::<Vec<_>>();
        assert!(std::ptr::eq(first, address));
        assert!(matches!(first, Expr::Literal {
            value: Literal::UInt64(0),
            ..
        }));
        for (i, expr) in rest.into_iter().enumerate() {
            assert!(
                matches!(expr, Expr::Literal { value: Literal::UInt64(v), .. } if *v == i as u64 + 1)
            );
        }
    }
}
