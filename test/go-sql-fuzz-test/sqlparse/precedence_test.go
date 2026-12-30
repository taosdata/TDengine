// Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This program is free software: you can use, redistribute, and/or modify
// it under the terms of the GNU Affero General Public License, version 3
// or later ("AGPL"), as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// FITNESS FOR A PARTICULAR PURPOSE.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

package sqlparser

import "testing"

func parseSelectExpr(t *testing.T, sql string) Expr {
	t.Helper()
	stmt, err := Parse(sql)
	if err != nil {
		t.Fatalf("parse failed for %q: %v", sql, err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	if len(sel.Select) != 1 {
		t.Fatalf("expected one select expr, got %d", len(sel.Select))
	}
	return sel.Select[0]
}

func requireRawExpr(t *testing.T, e Expr, kind string) *RawExpr {
	t.Helper()
	re, ok := e.(*RawExpr)
	if !ok {
		t.Fatalf("expected *RawExpr kind=%s, got %T", kind, e)
	}
	if re.Kind != kind {
		t.Fatalf("expected RawExpr kind=%s, got=%s", kind, re.Kind)
	}
	return re
}

func TestPrecedence_Arithmetic(t *testing.T) {
	// '*' must bind tighter than '+': 1 + (2 * 3)
	e := parseSelectExpr(t, "select 1 + 2 * 3;")
	add := requireRawExpr(t, e, "binary")
	if string(add.Op.Bytes) != "add" {
		t.Fatalf("expected add op, got %q", string(add.Op.Bytes))
	}
	_ = requireRawExpr(t, add.Right, "binary")
}

func TestPrecedence_Logic(t *testing.T) {
	// NOT binds tighter than AND: NOT(a > 1) AND (b > 1)
	e := parseSelectExpr(t, "select not a > 1 and b > 1;")
	andExpr := requireRawExpr(t, e, "binary")
	if string(andExpr.Op.Bytes) != "and" {
		t.Fatalf("expected and op, got %q", string(andExpr.Op.Bytes))
	}
	notExpr := requireRawExpr(t, andExpr.Left, "unary")
	if string(notExpr.Op.Bytes) != "not" {
		t.Fatalf("expected not op, got %q", string(notExpr.Op.Bytes))
	}
}

func TestPrecedence_ArrowVsCompare(t *testing.T) {
	// JSON extract should bind before comparison: (a->'x') = '1'
	e := parseSelectExpr(t, "select a->'x' = '1';")
	cmp := requireRawExpr(t, e, "cmp")
	_ = requireRawExpr(t, cmp.Left, "json")
}

func TestPrecedence_BitNotBindsTighterThanShift(t *testing.T) {
	// ~ must bind tighter than <<: (~1) << 1
	e := parseSelectExpr(t, "select ~1 << 1;")
	shift := requireRawExpr(t, e, "binary")
	if string(shift.Op.Bytes) != "bit_lshift" {
		t.Fatalf("expected bit_lshift op, got %q", string(shift.Op.Bytes))
	}
	not := requireRawExpr(t, shift.Left, "unary")
	if string(not.Op.Bytes) != "bit_not" {
		t.Fatalf("expected bit_not op, got %q", string(not.Op.Bytes))
	}
}

func TestPrecedence_XorBindsTighterThanMultiply(t *testing.T) {
	// ^ must bind tighter than *: (2 ^ 3) * 2, consistent with MySQL 8.0.
	e := parseSelectExpr(t, "select 2 ^ 3 * 2;")
	mul := requireRawExpr(t, e, "binary")
	if string(mul.Op.Bytes) != "mul" {
		t.Fatalf("expected mul op, got %q", string(mul.Op.Bytes))
	}
	xor := requireRawExpr(t, mul.Left, "binary")
	if string(xor.Op.Bytes) != "bit_xor" {
		t.Fatalf("expected bit_xor op, got %q", string(xor.Op.Bytes))
	}
}

func TestPrecedence_BitwiseBindsTighterThanComparison(t *testing.T) {
	// &, |, << and >> bind tighter than comparison: (5 & 2) = 2.
	e := parseSelectExpr(t, "select 5 & 2 = 2;")
	cmp := requireRawExpr(t, e, "cmp")
	and := requireRawExpr(t, cmp.Left, "binary")
	if string(and.Op.Bytes) != "bit_and" {
		t.Fatalf("expected bit_and op, got %q", string(and.Op.Bytes))
	}
}

func TestPrecedence_UnaryMinusBindsTighterThanXor(t *testing.T) {
	// unary - must bind tighter than ^: (-1) ^ 1
	e := parseSelectExpr(t, "select -1 ^ 1;")
	xor := requireRawExpr(t, e, "binary")
	if string(xor.Op.Bytes) != "bit_xor" {
		t.Fatalf("expected bit_xor op, got %q", string(xor.Op.Bytes))
	}
	neg := requireRawExpr(t, xor.Left, "unary")
	if string(neg.Op.Bytes) != "minus" {
		t.Fatalf("expected unary minus op, got %q", string(neg.Op.Bytes))
	}
}

func TestPrecedence_AndBindsTighterThanOr(t *testing.T) {
	// & binds tighter than |: 1 | (2 & 4)
	e := parseSelectExpr(t, "select 1 | 2 & 4;")
	or := requireRawExpr(t, e, "binary")
	if string(or.Op.Bytes) != "bit_or" {
		t.Fatalf("expected bit_or op, got %q", string(or.Op.Bytes))
	}
	and := requireRawExpr(t, or.Right, "binary")
	if string(and.Op.Bytes) != "bit_and" {
		t.Fatalf("expected bit_and op, got %q", string(and.Op.Bytes))
	}
}

func TestPrecedence_ComparisonLeftOfBitwise(t *testing.T) {
	// & binds tighter than comparison on the right side too: 1 = (1 & 1)
	e := parseSelectExpr(t, "select 1 = 1 & 1;")
	cmp := requireRawExpr(t, e, "cmp")
	and := requireRawExpr(t, cmp.Right, "binary")
	if string(and.Op.Bytes) != "bit_and" {
		t.Fatalf("expected bit_and op, got %q", string(and.Op.Bytes))
	}

	// | binds tighter than comparison: (1 | 2) = 3
	e = parseSelectExpr(t, "select 1 | 2 = 3;")
	cmp = requireRawExpr(t, e, "cmp")
	or := requireRawExpr(t, cmp.Left, "binary")
	if string(or.Op.Bytes) != "bit_or" {
		t.Fatalf("expected bit_or op, got %q", string(or.Op.Bytes))
	}
}
