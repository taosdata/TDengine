/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include "wideInteger.h"
#include "intx/int128.hpp"
#include "intx/intx.hpp"
#include <cmath>
#include <limits>

int32_t wideIntegerDivideFloat(double left, double right, int64_t* result) {
  if (right == 0) return -2;
  if (!std::isfinite(left) || !std::isfinite(right)) return -1;
  // intx normalization requires a nonzero numerator.
  if (left == 0) {
    *result = 0;
    return 0;
  }
  int leftExponent = 0, rightExponent = 0;
  double leftFraction = std::frexp(std::fabs(left), &leftExponent);
  double rightFraction = std::frexp(std::fabs(right), &rightExponent);
  // Align exact binary significands before division, avoiding a rounded double quotient.
  // The full range of double exponent differences requires more than 2048 bits.
  using Wide = intx::uint<4096>;
  Wide numerator(static_cast<uint64_t>(std::ldexp(leftFraction, 53)));
  Wide denominator(static_cast<uint64_t>(std::ldexp(rightFraction, 53)));
  int shift = leftExponent - rightExponent;
  if (shift >= 0) numerator = numerator << shift;
  else denominator = denominator << -shift;
  Wide quotient = numerator / denominator;
  bool negative = std::signbit(left) != std::signbit(right);
  Wide limit = Wide(uint64_t{1} << 63);
  if (quotient > limit || (!negative && quotient == limit)) return -1;
  uint64_t magnitude = static_cast<uint64_t>(quotient);
  if (negative && magnitude == (uint64_t{1} << 63)) *result = std::numeric_limits<int64_t>::min();
  else *result = negative ? -static_cast<int64_t>(magnitude) : static_cast<int64_t>(magnitude);
  return 0;
}

int32_t wideIntegerDivideMixed(uint64_t decimalLow, int64_t decimalHigh, int32_t scale, double floating,
                               bool decimalIsLeft, int64_t* result) {
  bool decimalNegative = decimalHigh < 0;
  intx::uint128 decimalBits(static_cast<uint64_t>(decimalHigh), decimalLow);
  if (decimalNegative) decimalBits = -decimalBits;
  if ((!decimalIsLeft && decimalBits == 0) || (decimalIsLeft && floating == 0)) return -2;
  if (!std::isfinite(floating)) return -1;
  // Check the divisor first so zero divided by zero remains an error.
  if ((decimalIsLeft && decimalBits == 0) || (!decimalIsLeft && floating == 0)) {
    *result = 0;
    return 0;
  }
  int exponent = 0;
  // A binary floating-point value is exactly mantissa * 2^(exponent - 53).
  double fraction = std::frexp(std::fabs(floating), &exponent);
  uint64_t mantissa = static_cast<uint64_t>(std::ldexp(fraction, 53));
  using Wide = intx::uint<2048>;
  Wide decimalValue(decimalBits), floatValue(mantissa);
  // Align the decimal scale and binary exponent before the integer division.
  // 2048 bits cover the full double exponent range and decimal(38) precision.
  for (int32_t index = 0; index < scale; ++index) floatValue *= Wide(10);
  exponent -= 53;
  if (exponent >= 0) floatValue = floatValue << exponent;
  else decimalValue = decimalValue << -exponent;
  Wide numerator = decimalIsLeft ? decimalValue : floatValue;
  Wide denominator = decimalIsLeft ? floatValue : decimalValue;
  Wide quotient = numerator / denominator;
  bool negative = decimalNegative != std::signbit(floating);
  Wide limit = Wide(uint64_t{1} << 63);
  if (quotient > limit || (!negative && quotient == limit)) return -1;
  uint64_t magnitude = static_cast<uint64_t>(quotient);
  if (negative && magnitude == (uint64_t{1} << 63)) *result = std::numeric_limits<int64_t>::min();
  else *result = negative ? -static_cast<int64_t>(magnitude) : static_cast<int64_t>(magnitude);
  return 0;
}


const UInt128  uInt128Zero = {0, 0};
const uint64_t k1e18 = 1000000000000000000LL;
const UInt128  uInt128_1e18 = {k1e18, 0};
const UInt128 uInt128One = {1, 0};
const UInt128 uInt128Two = {2, 0};

void makeUInt128(uint128* pUint128, uint64_t high, uint64_t low) {
  intx::uint128* pIntxUint = (intx::uint128*)pUint128;
  pIntxUint->hi = high;
  pIntxUint->lo = low;
}

uint64_t uInt128Hi(const UInt128* pInt) {
  intx::uint128 *pIntUint = (intx::uint128*)pInt;
  return pIntUint->hi;
}

uint64_t uInt128Lo(const UInt128* pInt) {
  intx::uint128 *pIntUint = (intx::uint128*)pInt;
  return pIntUint->lo;
}

void uInt128Add(UInt128* pLeft, const UInt128* pRight) {
  intx::uint128 *pX = (intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  *pX += *pY;
}
void uInt128Subtract(UInt128* pLeft, const UInt128* pRight) {
  intx::uint128 *pX = (intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  *pX -= *pY;
}
void uInt128Multiply(UInt128* pLeft, const UInt128* pRight) {
  intx::uint128 *pX = (intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  *pX *= *pY;
  /* __uint128_t *px = (__uint128_t*)pLeft;
  const __uint128_t *py = (__uint128_t*)pRight;
  *px = *px * *py; */
}
void uInt128Divide(UInt128* pLeft, const UInt128* pRight) {
  intx::uint128 *pX = (intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  *pX /= *pY;
  /* __uint128_t *px = (__uint128_t*)pLeft;
  const __uint128_t *py = (__uint128_t*)pRight;
  *px = *px / *py; */
}
void uInt128Mod(UInt128* pLeft, const UInt128* pRight) {
  intx::uint128 *pX = (intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  *pX %= *pY;
  /* __uint128_t *px = (__uint128_t*)pLeft;
  const __uint128_t *py = (__uint128_t*)pRight;
  *px = *px % *py; */
}
bool uInt128Lt(const UInt128* pLeft, const UInt128* pRight) {
  const intx::uint128 *pX = (const intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  return *pX < *pY;
}
bool uInt128Gt(const UInt128* pLeft, const UInt128* pRight) {
  const intx::uint128 *pX = (const intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  return *pX > *pY;
}
bool uInt128Eq(const UInt128* pLeft, const UInt128* pRight) {
  const intx::uint128 *pX = (const intx::uint128*)pLeft;
  const intx::uint128 *pY = (const intx::uint128*)pRight;
  return *pX == *pY;
}

Int128 makeInt128(int64_t high, uint64_t low) {
  Int128 int128 = {low, high};
  return int128;
}
int64_t int128Hi(const Int128* pUint128) {
  return pUint128->high;
}
uint64_t int128Lo(const Int128* pUint128) {
  return pUint128->low;
}
Int128 int128Abs(const Int128* pInt128) {
  if (int128Lt(pInt128, &int128Zero)) {
    return int128Negate(pInt128);
  }
  return *pInt128;
}
Int128 int128Negate(const Int128* pInt128) {
  uint64_t low = ~pInt128->low + 1;
  int64_t  high = ~pInt128->high;
  if (low == 0) high += 1;
  return makeInt128(high, low);
}
Int128 int128Add(const Int128* pLeft, const Int128* pRight) {
  intx::uint128 result = *(intx::uint128*)pLeft + *(intx::uint128*)pRight;
  return *(Int128*)&result;
}
Int128 int128Subtract(const Int128* pLeft, const Int128* pRight) {
  intx::uint128 result = *(intx::uint128*)pLeft - *(intx::uint128*)pRight;
  return *(Int128*)&result;
}
Int128 int128Multiply(const Int128* pLeft, const Int128* pRight) {
  intx::uint128 result = *(intx::uint128*)pLeft * *(intx::uint128*)pRight;
  return *(Int128*)&result;
}
Int128 int128Divide(const Int128* pLeft, const Int128* pRight) {
  intx::uint128 result = *(intx::uint128*)pLeft / *(intx::uint128*)pRight;
  return *(Int128*)&result;
}
Int128 int128Mod(const Int128* pLeft, const Int128* pRight) {
  intx::uint128 result = *(intx::uint128*)pLeft % *(intx::uint128*)pRight;
  return *(Int128*)&result;
}
bool int128Lt(const Int128* pLeft, const Int128* pRight) {
  return pLeft->high < pRight->high || (pLeft->high == pRight->high && pLeft->low < pRight->low);
}
bool int128Gt(const Int128* pLeft, const Int128* pRight) {
  return int128Lt(pRight, pLeft);
}
bool int128Eq(const Int128* pLeft, const Int128* pRight) {
  return pLeft->high == pRight->high && pLeft->low == pRight->low;
}
Int128 int128RightShift(const Int128* pLeft, int32_t shift) {
  intx::uint128 result = *(intx::uint128*)pLeft >> shift;
  return *(Int128*)&result;
}

const Int128 int128Zero = {0, 0};
const Int128 int128One = {1, 0};

UInt256 makeUint256(UInt128 high, UInt128 low) {
  UInt256 uint256 = {high, low};
  return uint256;
}
uint128 uInt256Hi(const UInt256* pUint256) {
  return pUint256->high;
}
uint128 uInt256Lo(const UInt256* pUint256) {
  return pUint256->low;
}
UInt256 uInt256Add(const UInt256* pLeft, const UInt256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft + *(intx::uint256*)pRight;
  return *(UInt256*)&result;
}
UInt256 uInt256Subtract(const UInt256* pLeft, const UInt256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft - *(intx::uint256*)pRight;
  return *(UInt256*)&result;
}
UInt256 uInt256Multiply(const UInt256* pLeft, const UInt256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft * *(intx::uint256*)pRight;
  return *(UInt256*)&result;
}
UInt256 uInt256Divide(const UInt256* pLeft, const UInt256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft / *(intx::uint256*)pRight;
  return *(UInt256*)&result;
}
UInt256 uInt256Mod(const UInt256* pLeft, const UInt256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft % *(intx::uint256*)pRight;
  return *(UInt256*)&result;
}
bool uInt256Lt(const UInt256* pLeft, const UInt256* pRight) {
  return *(intx::uint256*)pLeft < *(intx::uint256*)pRight;
}
bool uInt256Gt(const UInt256* pLeft, const UInt256* pRight) {
  return *(intx::uint256*)pLeft > *(intx::uint256*)pRight;
}
bool uInt256Eq(const UInt256* pLeft, const UInt256* pRight) {
  return *(intx::uint256*)pLeft == *(intx::uint256*)pRight;
}
UInt256 uInt256RightShift(const UInt256* pLeft, int32_t shift) {
  intx::uint256 result = *(intx::uint256*)pLeft >> shift;
  return *(UInt256*)&result;
}

Int256 makeInt256(Int128 high, UInt128 low) {
  Int256 int256 = {low, high};
  return int256;
}
Int128 int256Hi(const Int256* pUint256) {
  return pUint256->high;
}
UInt128 int256Lo(const Int256* pUint256) {
  return pUint256->low;
}
Int256 int256Abs(const Int256* pInt256) {
  if (int256Lt(pInt256, &int256Zero)) {
    return int256Negate(pInt256);
  }
  return *pInt256;
}

Int256 int256Negate(const Int256* pInt256) {
  return int256Subtract(&int256Zero, pInt256);
}
Int256 int256Add(const Int256* pLeft, const Int256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft + *(intx::uint256*)pRight;
  return *(Int256*)&result;
}
Int256 int256Subtract(const Int256* pLeft, const Int256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft - *(intx::uint256*)pRight;
  return *(Int256*)&result;
}
Int256 int256Multiply(const Int256* pLeft, const Int256* pRight) {
  intx::uint256 result = *(intx::uint256*)pLeft * *(intx::uint256*)pRight;
  return *(Int256*)&result;
}
Int256 int256Divide(const Int256* pLeft, const Int256* pRight) {
  Int256 l = *pLeft, r = *pRight;
  bool   leftNegative = int256Lt(pLeft, &int256Zero), rightNegative = int256Lt(pRight, &int256Zero);
  if (leftNegative) {
    l = int256Abs(pLeft);
  }
  if (rightNegative) {
    r = int256Abs(pRight);
  }
  intx::uint256 result = *(intx::uint256*)&l / *(intx::uint256*)&r;
  Int256 res =  *(Int256*)&result;
  if (leftNegative != rightNegative)
    res = int256Negate(&res);
  return res;
}

Int256 int256Mod(const Int256* pLeft, const Int256* pRight) {
  Int256 left = *pLeft, right = *pRight;
  bool leftNegative = int256Lt(pLeft, &int256Zero);
  if (leftNegative) {
    left = int256Abs(&left);
  }
  bool rightNegate = int256Lt(pRight, &int256Zero);
  if (rightNegate) right = int256Abs(pRight);
  intx::uint256 result = *(intx::uint256*)&left % *(intx::uint256*)&right;
  Int256 res =  *(Int256*)&result;
  if (leftNegative) res = int256Negate(&res);
  return res;
}
bool int256Lt(const Int256* pLeft, const Int256* pRight) {
  Int128  hiLeft = int256Hi(pLeft), hiRight = int256Hi(pRight);
  UInt128 lowLeft = int256Lo(pLeft), lowRight = int256Lo(pRight);
  return int128Lt(&hiLeft, &hiRight) || (int128Eq(&hiLeft, &hiRight) && uInt128Lt(&lowLeft, &lowRight));
}
bool int256Gt(const Int256* pLeft, const Int256* pRight) {
  return int256Lt(pRight, pLeft);
}
bool int256Eq(const Int256* pLeft, const Int256* pRight) {
  Int128  hiLeft = int256Hi(pLeft), hiRight = int256Hi(pRight);
  UInt128 lowLeft = int256Lo(pLeft), lowRight = int256Lo(pRight);
  return int128Eq(&hiLeft, &hiRight) && uInt128Eq(&lowLeft, &lowRight);
}
Int256 int256RightShift(const Int256* pLeft, int32_t shift) {
  intx::uint256 result = *(intx::uint256*)pLeft >> shift;
  return *(Int256*)&result;
}

const Int256 int256One = {uInt128One, int128Zero};
const Int256 int256Zero = {uInt128Zero, int128Zero};
const Int256 int256Two = {uInt128Two, int128Zero};
