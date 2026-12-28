#include <gtest/gtest.h>

#include <vector>

#include "tencode.h"

TEST(EncodeBounds, DecodesIndependentUnsignedBoundaryBytes) {
  struct Boundary {
    std::vector<uint8_t> wire;
    uint32_t expected;
  };
  for (const auto &boundary : {Boundary{{0x00}, 0}, Boundary{{0x7f}, 127}, Boundary{{0x80, 0x01}, 128},
                               Boundary{{0xff, 0xff, 0xff, 0xff, 0x0f}, UINT32_MAX},
                               Boundary{{0x80, 0x80, 0x80, 0x80, 0x00}, 0}}) {
    auto wire = boundary.wire;
    SDecoder decoder{};
    tDecoderInit(&decoder, wire.data(), wire.size());
    uint32_t output = 123;
    ASSERT_EQ(0, tDecodeU32v(&decoder, &output));
    EXPECT_EQ(boundary.expected, output);
    EXPECT_EQ(wire.size(), decoder.pos);
    tDecoderClear(&decoder);
  }
}

TEST(EncodeBounds, RejectsTruncatedUnsignedValuesWithoutPublishingOutput) {
  std::vector<uint8_t> maximum{0xff, 0xff, 0xff, 0xff, 0x0f};
  for (size_t length = 0; length < maximum.size(); ++length) {
    SDecoder decoder{};
    tDecoderInit(&decoder, maximum.data(), length);
    uint32_t output = 123;
    EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE, tDecodeU32v(&decoder, &output));
    EXPECT_EQ(123, output);
    tDecoderClear(&decoder);
  }
}

TEST(EncodeBounds, RejectsFifthByteOverflowAndSixByteContinuation) {
  for (auto wire : {std::vector<uint8_t>{0xff, 0xff, 0xff, 0xff, 0x10},
                    std::vector<uint8_t>{0x80, 0x80, 0x80, 0x80, 0x80, 0x00},
                    std::vector<uint8_t>{0xff, 0xff, 0xff, 0xff, 0xff, 0x01}}) {
    SDecoder decoder{};
    tDecoderInit(&decoder, wire.data(), wire.size());
    uint32_t output = 123;
    EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE, tDecodeU32v(&decoder, &output));
    EXPECT_EQ(123, output);
    EXPECT_EQ(5, decoder.pos);
    tDecoderClear(&decoder);
  }
}

TEST(EncodeBounds, RejectsOverflowWhenCallerSkipsValue) {
  uint8_t wire[] = {0x80, 0x80, 0x80, 0x80, 0x80, 0x00};
  SDecoder decoder{};
  tDecoderInit(&decoder, wire, sizeof(wire));
  EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE, tDecodeU32v(&decoder, nullptr));
  EXPECT_EQ(5, decoder.pos);
  tDecoderClear(&decoder);
}

TEST(EncodeBounds, SignedWrapperPreservesBoundsAndOutput) {
  struct Boundary {
    std::vector<uint8_t> wire;
    int32_t expected;
  };
  for (const auto &boundary : {Boundary{{0x00}, 0}, Boundary{{0x01}, -1}, Boundary{{0x02}, 1},
                               Boundary{{0xfe, 0xff, 0xff, 0xff, 0x0f}, INT32_MAX},
                               Boundary{{0xff, 0xff, 0xff, 0xff, 0x0f}, INT32_MIN}}) {
    auto wire = boundary.wire;
    SDecoder decoder{};
    tDecoderInit(&decoder, wire.data(), wire.size());
    int32_t output = 123;
    ASSERT_EQ(0, tDecodeI32v(&decoder, &output));
    EXPECT_EQ(boundary.expected, output);
    tDecoderClear(&decoder);
  }
  uint8_t overflow[] = {0xff, 0xff, 0xff, 0xff, 0x10};
  SDecoder decoder{};
  tDecoderInit(&decoder, overflow, sizeof(overflow));
  int32_t output = 123;
  EXPECT_EQ(TSDB_CODE_OUT_OF_RANGE, tDecodeI32v(&decoder, &output));
  EXPECT_EQ(123, output);
  tDecoderClear(&decoder);
}
