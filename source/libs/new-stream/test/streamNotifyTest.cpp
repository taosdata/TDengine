/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

#define ALLOW_FORBID_FUNC

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cJSON.h"
#include "cmdnodes.h"
#include "streamInt.h"
#include "streamNotifyPersist.h"
#include "streamTaskStats.h"
#include "stub.h"
#include "tconv.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tstrbuild.h"

extern "C" {
#include "tcurl.h"

// Keep curl_ws_send real; inject backpressure below its frame encoder.
struct Curl_easy;
CURLcode Curl_senddata(struct Curl_easy*, const void*, size_t, size_t*);
}

namespace {

constexpr size_t kFramePayloadBytes = 256 * 1024;
constexpr size_t kTestPayloadBytes = 2 * 1024 * 1024 + 37;
constexpr int    kSocketTimeoutSec = 10;

struct WebSocketFrame {
  bool        fin = false;
  uint8_t     opcode = 0;
  bool        masked = false;
  std::string payload;
};

struct TcurlSendCall {
  size_t       requested = 0;
  size_t       sent = 0;
  curl_off_t   fragsize = 0;
  unsigned int flags = 0;
};

struct NestedPersistSink {
  std::vector<std::string> rows;

  static int32_t send(void* param, const SStreamNotifyUnit* pUnit, int8_t* pResult) {
    auto* self = static_cast<NestedPersistSink*>(param);
    for (int32_t i = 0; i < pUnit->numOfRows; ++i) {
      self->rows.emplace_back(pUnit->pRows[i].data, pUnit->pRows[i].len);
    }
    *pResult = STREAM_NOTIFY_SUBMIT_OK;
    return TSDB_CODE_SUCCESS;
  }
};

struct TcurlSendState {
  int32_t                    connectCalls = 0;
  std::vector<TcurlSendCall> calls;
  std::string                payload;
};

TcurlSendState gTcurlSendState;
int32_t        gCurlWsSendCalls = 0;
curl_socket_t  gCurlActiveSocket = CURL_SOCKET_BAD;

struct BlockingTcurlState {
  std::mutex              mutex;
  std::condition_variable entered;
  std::condition_variable released;
  bool                    workerEntered = false;
  bool                    workerReleased = false;
};

BlockingTcurlState gBlockingTcurlState;

CURLcode FailCurlWsSend(CURL*, const void*, size_t, size_t* sent, curl_off_t, unsigned int) {
  ++gCurlWsSendCalls;
  *sent = 0;
  return CURLE_SEND_ERROR;
}

CURLcode BlockCurlSocketSend(Curl_easy*, const void*, size_t, size_t* sent) {
  *sent = 0;
  return CURLE_AGAIN;
}

CURLcode RetryCurlWsSend(CURL*, const void*, size_t buflen, size_t* sent, curl_off_t, unsigned int) {
  ++gCurlWsSendCalls;
  if (gCurlWsSendCalls == 1) {
    *sent = 0;
    return CURLE_AGAIN;
  }

  *sent = buflen;
  return CURLE_OK;
}

CURLcode PartiallySendBeforeAgain(CURL*, const void*, size_t buflen, size_t* sent, curl_off_t, unsigned int) {
  ++gCurlWsSendCalls;
  *sent = buflen - 1;
  return CURLE_AGAIN;
}

CURLcode MockCurlEasyGetinfo(CURL*, int info, ...) {
  if (info != CURLINFO_ACTIVESOCKET) {
    return CURLE_BAD_FUNCTION_ARGUMENT;
  }

  va_list args;
  va_start(args, info);
  curl_socket_t* socket = va_arg(args, curl_socket_t*);
  va_end(args);
  *socket = gCurlActiveSocket;
  return CURLE_OK;
}

int32_t MockTcurlConnect(CURL** ppConn, const char*) {
  ++gTcurlSendState.connectCalls;
  *ppConn = nullptr;
  return TSDB_CODE_SUCCESS;
}

int32_t RejectDirectTcurlConnect(CURL**, const char*) { return TSDB_CODE_FAILED; }

int32_t BlockTcurlGetConnection(const char*, SCURL** ppConn) {
  *ppConn = nullptr;
  std::unique_lock<std::mutex> lock(gBlockingTcurlState.mutex);
  gBlockingTcurlState.workerEntered = true;
  gBlockingTcurlState.entered.notify_one();
  gBlockingTcurlState.released.wait(lock, [] { return gBlockingTcurlState.workerReleased; });
  return TSDB_CODE_RPC_NETWORK_BUSY;
}

int32_t MockTcurlSend(SCURL*, const void* buffer, size_t buflen, size_t* sent, curl_off_t fragsize,
                      unsigned int flags) {
  size_t accepted = buflen;
  if (fragsize > 0 && buflen > 1) {
    accepted = buflen - 1;
  }

  TcurlSendCall call;
  call.requested = buflen;
  call.sent = accepted;
  call.fragsize = fragsize;
  call.flags = flags;
  gTcurlSendState.calls.push_back(call);
  gTcurlSendState.payload.append(static_cast<const char*>(buffer), accepted);
  *sent = accepted;
  return TSDB_CODE_SUCCESS;
}

class LoopbackWebSocketServer {
 public:
  ~LoopbackWebSocketServer() {
    if (listenFd_ >= 0) {
      shutdown(listenFd_, SHUT_RDWR);
    }
    Wait();
    if (listenFd_ >= 0) {
      close(listenFd_);
    }
  }

  bool Start(SSL_CTX* tlsContext = nullptr) {
    tlsContext_ = tlsContext;
    listenFd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd_ < 0) {
      error_ = std::string("socket failed: ") + strerror(errno);
      return false;
    }

    int reuse = 1;
    if (setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
      error_ = std::string("setsockopt failed: ") + strerror(errno);
      return false;
    }

    sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      error_ = std::string("bind failed: ") + strerror(errno);
      return false;
    }
    if (listen(listenFd_, 1) != 0) {
      error_ = std::string("listen failed: ") + strerror(errno);
      return false;
    }

    socklen_t addrLen = sizeof(addr);
    if (getsockname(listenFd_, reinterpret_cast<sockaddr*>(&addr), &addrLen) != 0) {
      error_ = std::string("getsockname failed: ") + strerror(errno);
      return false;
    }
    port_ = ntohs(addr.sin_port);
    thread_ = std::thread(&LoopbackWebSocketServer::Run, this);
    return true;
  }

  void Wait() {
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  std::string Url() const {
    return std::string(tlsContext_ == nullptr ? "ws://" : "wss://") + "127.0.0.1:" + std::to_string(port_) + "/notify";
  }

  const std::string&                 Error() const { return error_; }
  const std::vector<WebSocketFrame>& Frames() const { return frames_; }

 private:
  bool SendAll(int fd, const void* data, size_t len, std::string* error) {
    const char* pos = static_cast<const char*>(data);
    while (len > 0) {
#ifdef MSG_NOSIGNAL
      ssize_t n = tls_ ? SSL_write(tls_.get(), pos, static_cast<int>(len)) : send(fd, pos, len, MSG_NOSIGNAL);
#else
      ssize_t n = tls_ ? SSL_write(tls_.get(), pos, static_cast<int>(len)) : send(fd, pos, len, 0);
#endif
      if (!tls_ && n < 0 && errno == EINTR) {
        continue;
      }
      if (n <= 0) {
        *error = std::string("send failed: ") + strerror(errno);
        return false;
      }
      pos += n;
      len -= static_cast<size_t>(n);
    }
    return true;
  }

  bool ReadExact(int fd, void* data, size_t len) {
    char* pos = static_cast<char*>(data);
    while (len > 0) {
      ssize_t n = tls_ ? SSL_read(tls_.get(), pos, static_cast<int>(len)) : recv(fd, pos, len, 0);
      if (!tls_ && n < 0 && errno == EINTR) {
        continue;
      }
      if (n <= 0) {
        if (n < 0) {
          error_ = std::string("recv failed: ") + strerror(errno);
        }
        return false;
      }
      pos += n;
      len -= static_cast<size_t>(n);
    }
    return true;
  }

  bool ReadHttpRequest(int fd, std::string* request) {
    char buffer[1024];
    while (request->find("\r\n\r\n") == std::string::npos) {
      ssize_t n = tls_ ? SSL_read(tls_.get(), buffer, sizeof(buffer)) : recv(fd, buffer, sizeof(buffer), 0);
      if (!tls_ && n < 0 && errno == EINTR) {
        continue;
      }
      if (n <= 0) {
        error_ = n == 0 ? "connection closed during WebSocket handshake"
                        : std::string("handshake recv failed: ") + strerror(errno);
        return false;
      }
      request->append(buffer, static_cast<size_t>(n));
      if (request->size() > 16 * 1024) {
        error_ = "WebSocket handshake headers are too large";
        return false;
      }
    }
    return true;
  }

  bool SendHandshakeResponse(int fd, const std::string& request) {
    const std::string header = "Sec-WebSocket-Key:";
    size_t            begin = request.find(header);
    if (begin == std::string::npos) {
      error_ = "missing Sec-WebSocket-Key";
      return false;
    }
    begin += header.size();
    while (begin < request.size() && (request[begin] == ' ' || request[begin] == '\t')) {
      ++begin;
    }
    size_t end = request.find("\r\n", begin);
    if (end == std::string::npos) {
      error_ = "unterminated Sec-WebSocket-Key";
      return false;
    }

    std::string challenge = request.substr(begin, end - begin);
    challenge += "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    unsigned char digest[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(challenge.data()), challenge.size(), digest);

    unsigned char encoded[4 * ((SHA_DIGEST_LENGTH + 2) / 3) + 1] = {};
    int           encodedLen = EVP_EncodeBlock(encoded, digest, SHA_DIGEST_LENGTH);
    if (encodedLen <= 0) {
      error_ = "failed to encode Sec-WebSocket-Accept";
      return false;
    }

    std::string response =
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Accept: ";
    response.append(reinterpret_cast<const char*>(encoded), static_cast<size_t>(encodedLen));
    response += "\r\n\r\n";
    return SendAll(fd, response.data(), response.size(), &error_);
  }

  bool ReadFrame(int fd, WebSocketFrame* frame) {
    uint8_t header[2];
    if (!ReadExact(fd, header, sizeof(header))) {
      return false;
    }

    frame->fin = (header[0] & 0x80) != 0;
    frame->opcode = header[0] & 0x0f;
    frame->masked = (header[1] & 0x80) != 0;
    uint64_t payloadLen = header[1] & 0x7f;
    if (payloadLen == 126) {
      uint8_t extended[2];
      if (!ReadExact(fd, extended, sizeof(extended))) {
        return false;
      }
      payloadLen = (static_cast<uint64_t>(extended[0]) << 8) | extended[1];
    } else if (payloadLen == 127) {
      uint8_t extended[8];
      if (!ReadExact(fd, extended, sizeof(extended))) {
        return false;
      }
      payloadLen = 0;
      for (uint8_t byte : extended) {
        payloadLen = (payloadLen << 8) | byte;
      }
    }
    if (payloadLen > 16 * 1024 * 1024) {
      error_ = "WebSocket frame exceeds test safety limit";
      return false;
    }

    uint8_t mask[4] = {};
    if (frame->masked && !ReadExact(fd, mask, sizeof(mask))) {
      return false;
    }
    frame->payload.resize(static_cast<size_t>(payloadLen));
    if (payloadLen > 0 && !ReadExact(fd, &frame->payload[0], static_cast<size_t>(payloadLen))) {
      return false;
    }
    if (frame->masked) {
      for (size_t i = 0; i < frame->payload.size(); ++i) {
        frame->payload[i] = static_cast<char>(static_cast<uint8_t>(frame->payload[i]) ^ mask[i % 4]);
      }
    }
    return true;
  }

  void Run() {
    pollfd pollFd = {listenFd_, POLLIN, 0};
    int    pollResult = poll(&pollFd, 1, kSocketTimeoutSec * 1000);
    if (pollResult <= 0) {
      error_ = pollResult == 0 ? "timed out waiting for WebSocket connection"
                               : std::string("poll failed: ") + strerror(errno);
      return;
    }

    int clientFd = accept(listenFd_, nullptr, nullptr);
    if (clientFd < 0) {
      error_ = std::string("accept failed: ") + strerror(errno);
      return;
    }

#ifdef SO_NOSIGPIPE
    int noSigPipe = 1;
    if (setsockopt(clientFd, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, sizeof(noSigPipe)) != 0) {
      error_ = std::string("failed to disable SIGPIPE: ") + strerror(errno);
      close(clientFd);
      return;
    }
#endif

    timeval timeout = {kSocketTimeoutSec, 0};
    setsockopt(clientFd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(clientFd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    if (tlsContext_ != nullptr) {
      // A client rejecting the certificate can close while OpenSSL is still writing handshake data.
      sigset_t signals;
      sigemptyset(&signals);
      sigaddset(&signals, SIGPIPE);
      pthread_sigmask(SIG_BLOCK, &signals, nullptr);
      tls_.reset(SSL_new(tlsContext_));
      if (!tls_ || SSL_set_fd(tls_.get(), clientFd) != 1 || SSL_accept(tls_.get()) != 1) {
        error_ = "TLS handshake failed";
        close(clientFd);
        return;
      }
    }

    std::string request;
    if (!ReadHttpRequest(clientFd, &request) || !SendHandshakeResponse(clientFd, request)) {
      close(clientFd);
      return;
    }

    bool messageComplete = false;
    while (true) {
      WebSocketFrame frame;
      if (!ReadFrame(clientFd, &frame)) {
        if (messageComplete && error_.empty()) {
          break;
        }
        if (error_.empty()) {
          error_ = "connection closed before a complete WebSocket message";
        }
        break;
      }
      if (frame.opcode == 0x8) {
        break;
      }
      if (frame.opcode == 0x1 || frame.opcode == 0x0) {
        frames_.push_back(std::move(frame));
        messageComplete = frames_.back().fin;
        if (messageComplete) {
          break;
        }
      }
    }
    close(clientFd);
  }

  int                         listenFd_ = -1;
  uint16_t                    port_ = 0;
  std::thread                 thread_;
  std::string                 error_;
  std::vector<WebSocketFrame> frames_;
  SSL_CTX*                                  tlsContext_ = nullptr;
  std::unique_ptr<SSL, decltype(&SSL_free)> tls_{nullptr, SSL_free};
};

CURL* gTlsConnectionTemplate = nullptr;

CURL* InitCurlWithTestTrust() { return curl_easy_duphandle(gTlsConnectionTemplate); }

class TcurlTlsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> keyContext(EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr),
                                                                           EVP_PKEY_CTX_free);
    ASSERT_NE(keyContext, nullptr);
    ASSERT_EQ(EVP_PKEY_keygen_init(keyContext.get()), 1);
    ASSERT_EQ(EVP_PKEY_CTX_set_rsa_keygen_bits(keyContext.get(), 2048), 1);
    EVP_PKEY* key = nullptr;
    ASSERT_EQ(EVP_PKEY_keygen(keyContext.get(), &key), 1);
    key_.reset(key);
    certificate_.reset(X509_new());
    ASSERT_NE(certificate_, nullptr);
    ASSERT_EQ(X509_set_version(certificate_.get(), 2), 1);
    ASSERT_EQ(ASN1_INTEGER_set(X509_get_serialNumber(certificate_.get()), 1), 1);
    ASSERT_NE(X509_gmtime_adj(X509_getm_notBefore(certificate_.get()), -7200), nullptr);
    ASSERT_EQ(X509_set_pubkey(certificate_.get(), key_.get()), 1);
    X509_NAME* name = X509_get_subject_name(certificate_.get());
    ASSERT_EQ(X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                                         reinterpret_cast<const unsigned char*>("notification test"), -1, -1, 0),
              1);
    ASSERT_EQ(X509_set_issuer_name(certificate_.get(), name), 1);
    context_.reset(SSL_CTX_new(TLS_server_method()));
    ASSERT_NE(context_, nullptr);
    connectionTemplate_.reset(curl_easy_init());
    ASSERT_NE(connectionTemplate_, nullptr);
    ASSERT_EQ(curl_easy_setopt(connectionTemplate_.get(), CURLOPT_NOPROXY, "*"), CURLE_OK);
  }

  void TearDown() override {
    stub_.reset(curl_easy_init);
    gTlsConnectionTemplate = nullptr;
  }

  void StartServer(const char* subjectAltName, bool trustCertificate, long expiresInSeconds = 3600) {
    ASSERT_NE(X509_gmtime_adj(X509_getm_notAfter(certificate_.get()), expiresInSeconds), nullptr);
    std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> extension(
        X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, const_cast<char*>(subjectAltName)),
        X509_EXTENSION_free);
    ASSERT_NE(extension, nullptr);
    ASSERT_EQ(X509_add_ext(certificate_.get(), extension.get(), -1), 1);
    ASSERT_GT(X509_sign(certificate_.get(), key_.get(), EVP_sha256()), 0);
    ASSERT_EQ(SSL_CTX_use_certificate(context_.get(), certificate_.get()), 1);
    ASSERT_EQ(SSL_CTX_use_PrivateKey(context_.get(), key_.get()), 1);

    if (trustCertificate) {
      std::unique_ptr<BIO, decltype(&BIO_free)> pem(BIO_new(BIO_s_mem()), BIO_free);
      ASSERT_NE(pem, nullptr);
      ASSERT_EQ(PEM_write_bio_X509(pem.get(), certificate_.get()), 1);
      char* data = nullptr;
      long  size = BIO_get_mem_data(pem.get(), &data);
      ASSERT_GT(size, 0);
      curl_blob ca = {data, static_cast<size_t>(size), CURL_BLOB_COPY};
      ASSERT_EQ(curl_easy_setopt(connectionTemplate_.get(), CURLOPT_CAINFO_BLOB, &ca), CURLE_OK);
    }
    // Inject only a test-local trust anchor; tcurlConnect and the TLS/WebSocket handshake remain real.
    gTlsConnectionTemplate = connectionTemplate_.get();
    stub_.set(curl_easy_init, InitCurlWithTestTrust);
    ASSERT_TRUE(server_.Start(context_.get())) << server_.Error();
  }

  void CheckConnection(bool expectedSuccess) {
    const std::string url = server_.Url();
    SCURL             connection = {};
    connection.url = taosStrdup(url.c_str());
    ASSERT_NE(connection.url, nullptr);
    int32_t code = tcurlConnect(&connection.pConn, url.c_str());
    EXPECT_EQ(code == TSDB_CODE_SUCCESS, expectedSuccess);
    EXPECT_EQ(connection.pConn != nullptr, expectedSuccess);
    if (code == TSDB_CODE_SUCCESS && connection.pConn != nullptr) {
      const char payload[] = "notification";
      size_t     sent = 0;
      EXPECT_EQ(tcurlSend(&connection, payload, sizeof(payload) - 1, &sent, 0, CURLWS_TEXT, taosGetMonoTimestampMs()),
                TSDB_CODE_SUCCESS);
      EXPECT_EQ(sent, sizeof(payload) - 1);
    }
    tcurlClose(&connection);
    server_.Wait();
    if (expectedSuccess) {
      EXPECT_TRUE(server_.Error().empty()) << server_.Error();
      ASSERT_EQ(server_.Frames().size(), 1U);
      EXPECT_EQ(server_.Frames()[0].payload, "notification");
    } else {
      EXPECT_TRUE(server_.Frames().empty());
    }
  }

 private:
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key_{nullptr, EVP_PKEY_free};
  std::unique_ptr<X509, decltype(&X509_free)>         certificate_{nullptr, X509_free};
  std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)>   context_{nullptr, SSL_CTX_free};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> connectionTemplate_{nullptr, curl_easy_cleanup};
  LoopbackWebSocketServer                             server_;
  Stub                                                stub_;
};

// Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7120477311
TEST_F(TcurlTlsTest, RejectsUntrustedCertificate) {
  ASSERT_NO_FATAL_FAILURE(StartServer("IP:127.0.0.1", false));
  CheckConnection(false);
}

TEST_F(TcurlTlsTest, RejectsTrustedCertificateWithWrongHost) {
  ASSERT_NO_FATAL_FAILURE(StartServer("DNS:notification.invalid", true));
  CheckConnection(false);
}

TEST_F(TcurlTlsTest, RejectsExpiredTrustedCertificate) {
  ASSERT_NO_FATAL_FAILURE(StartServer("IP:127.0.0.1", true, -3600));
  CheckConnection(false);
}

TEST_F(TcurlTlsTest, SendsNotificationWithTrustedMatchingCertificate) {
  ASSERT_NO_FATAL_FAILURE(StartServer("IP:127.0.0.1", true));
  CheckConnection(true);
}

struct ArrayDeleter {
  void operator()(SArray* array) const { taosArrayDestroy(array); }
};

struct JsonDeleter {
  void operator()(cJSON* json) const { cJSON_Delete(json); }
};

class StreamNotifyContentTest : public ::testing::Test {
 protected:
  void SetUp() override {
    originalCharset_ = atomic_load_ptr(&tsCharsetCxt);
    void *charset = taosConvInit("GBK");
    ASSERT_NE(nullptr, charset);
    atomic_store_ptr(&tsCharsetCxt, charset);
  }

  void TearDown() override {
    atomic_store_ptr(&tsCharsetCxt, originalCharset_);
  }

 private:
  void* originalCharset_ = nullptr;
};

TEST_F(StreamNotifyContentTest, ResultStringsPreserveNcharAsUtf8) {
  const std::u32string wideValues[] = {U"PLK-202612345", U"配料卡-\U0001F600", U"A\"\\\nB", U""};
  const char*          values[] = {"PLK-202612345", u8"配料卡-\U0001F600", "A\"\\\nB", ""};
  const int32_t        rows = 5;
  SSDataBlock*         rawBlock = nullptr;
  ASSERT_EQ(createDataBlock(&rawBlock), TSDB_CODE_SUCCESS);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(rawBlock, blockDataDestroy);
  ASSERT_NE(block, nullptr);
  std::unique_ptr<SArray, ArrayDeleter> fields(taosArrayInit(2, sizeof(SFieldWithOptions)));
  ASSERT_NE(fields, nullptr);

  for (int8_t type : {TSDB_DATA_TYPE_NCHAR, TSDB_DATA_TYPE_VARCHAR}) {
    SColumnInfoData column = createColumnInfoData(type, 128, type);
    ASSERT_EQ(blockDataAppendColInfo(block.get(), &column), TSDB_CODE_SUCCESS);
    SFieldWithOptions field = {};
    tstrncpy(field.name, type == TSDB_DATA_TYPE_NCHAR ? u8"配料卡" : "varchar", sizeof(field.name));
    ASSERT_NE(taosArrayPush(fields.get(), &field), nullptr);
  }
  ASSERT_EQ(blockDataEnsureCapacity(block.get(), rows), TSDB_CODE_SUCCESS);
  block->info.rows = rows;

  for (int32_t colIdx = 0; colIdx < 2; ++colIdx) {
    auto* column = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, colIdx));
    for (int32_t row = 0; row < rows - 1; ++row) {
      const char* data = colIdx == 0 ? reinterpret_cast<const char*>(wideValues[row].data()) : values[row];
      int32_t len = static_cast<int32_t>(colIdx == 0 ? wideValues[row].size() * sizeof(TdUcs4) : strlen(values[row]));
      std::vector<char> cell(VARSTR_HEADER_SIZE + len);
      varDataSetLen(cell.data(), len);
      memcpy(varDataVal(cell.data()), data, len);
      ASSERT_EQ(colDataSetVal(column, row, cell.data(), false), TSDB_CODE_SUCCESS);
    }
    ASSERT_EQ(colDataSetVal(column, rows - 1, nullptr, true), TSDB_CODE_SUCCESS);
  }

  SStreamRunnerTask task = {};
  char*             content = nullptr;
  bool              hasRows = false;
  int32_t code = streamBuildBlockResultNotifyContent(&task, block.get(), &content, fields.get(), 0, rows - 1, &hasRows);
  std::unique_ptr<char, decltype(&cJSON_free)> ownedContent(content, cJSON_free);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_TRUE(hasRows);
  ASSERT_NE(content, nullptr);
  std::unique_ptr<cJSON, JsonDeleter> root(cJSON_Parse(content));
  ASSERT_NE(root, nullptr);
  cJSON* result = cJSON_GetObjectItemCaseSensitive(root.get(), "result");
  cJSON* data = cJSON_GetObjectItemCaseSensitive(result, "data");
  ASSERT_EQ(cJSON_GetArraySize(data), rows);
  for (int32_t row = 0; row < rows; ++row) {
    for (const char* name : {u8"配料卡", "varchar"}) {
      cJSON* value = cJSON_GetObjectItemCaseSensitive(cJSON_GetArrayItem(data, row), name);
      if (row == rows - 1) {
        EXPECT_TRUE(cJSON_IsNull(value));
      } else {
        EXPECT_STREQ(cJSON_GetStringValue(value), values[row]);
      }
    }
  }
}

TEST_F(StreamNotifyContentTest, PersistResultDoesNotCountTrailingFieldSeparators) {
  const int32_t rows = 1000;
  SSDataBlock* rawBlock = nullptr;
  ASSERT_EQ(createDataBlock(&rawBlock), TSDB_CODE_SUCCESS);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(rawBlock, blockDataDestroy);
  std::unique_ptr<SArray, ArrayDeleter> fields(taosArrayInit(1, sizeof(SFieldWithOptions)));
  ASSERT_NE(fields, nullptr);
  SFieldWithOptions field = {};
  tstrncpy(field.name, "v", sizeof(field.name));
  ASSERT_NE(taosArrayPush(fields.get(), &field), nullptr);
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 32, 0);
  ASSERT_EQ(blockDataAppendColInfo(block.get(), &column), TSDB_CODE_SUCCESS);
  ASSERT_EQ(blockDataEnsureCapacity(block.get(), rows), TSDB_CODE_SUCCESS);
  block->info.rows = rows;

  char cell[VARSTR_HEADER_SIZE + 23];
  varDataSetLen(cell, 23);
  memset(varDataVal(cell), 'x', 23);
  auto* pColumn = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, 0));
  for (int32_t row = 0; row < rows; ++row) {
    ASSERT_EQ(colDataSetVal(pColumn, row, cell, false), TSDB_CODE_SUCCESS);
  }

  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  tstrncpy(openParam.streamName, "d.s", sizeof(openParam.streamName));
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  tstrncpy(openParam.target.ctbName, "stream_notifications_result", sizeof(openParam.target.ctbName));
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;
  SStreamRunnerTask task = {};
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &task.task.persistNotify), TSDB_CODE_SUCCESS);
  char* content = nullptr;
  const int32_t code = streamBuildBlockResultNotifyContent(&task, block.get(), &content, fields.get(), 0, rows - 1,
                                                           nullptr);
  std::unique_ptr<char, decltype(&cJSON_free)> ownedContent(content, cJSON_free);
  EXPECT_EQ(code, TSDB_CODE_SUCCESS);
  if (code == TSDB_CODE_SUCCESS) {
    ASSERT_NE(content, nullptr);
    EXPECT_EQ(strlen(content), 32064u);
    SSTriggerCalcParam param = {};
    param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
    param.resultNotifyContent = content;
    SStreamNotifyPersistStats stats = {};
    EXPECT_EQ(streamNotifyPersistCollectRound(&task.task, nullptr, "t", STREAM_TRIGGER_COUNT, 1,
                                              TSDB_TIME_PRECISION_MILLI, &param, 1, &stats),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(sink.rows.size(), 1u);
  }
  EXPECT_EQ(streamNotifyPersistClose(&task.task.persistNotify, false), TSDB_CODE_SUCCESS);
}

class StreamNotifyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    originalFrameSizeKb_ = tsStreamNotifyFrameSize;
    tsStreamNotifyFrameSize = static_cast<int32_t>(kFramePayloadBytes / 1024);
  }

  void TearDown() override { tsStreamNotifyFrameSize = originalFrameSizeKb_; }

 private:
  int32_t originalFrameSizeKb_ = 0;
};

class StreamNotifyAsyncTest : public StreamNotifyTest {
 protected:
  void SetUp() override {
    StreamNotifyTest::SetUp();
    ASSERT_EQ(streamNotifyWorkerPoolInit(&gStreamMgmt.notifyWorkerPool, 1), TSDB_CODE_SUCCESS);
  }

  void TearDown() override {
    streamNotifyWorkerPoolDestroy(&gStreamMgmt.notifyWorkerPool);
    StreamNotifyTest::TearDown();
  }
};

class StreamNotifyBlockedWorkerTest : public StreamNotifyTest {
 protected:
  void SetUp() override {
    StreamNotifyTest::SetUp();
    originalParamPoolSizeKb_ = tsStreamNotifyParamPoolSize;
    tsStreamNotifyParamPoolSize = 1;
    {
      std::lock_guard<std::mutex> lock(gBlockingTcurlState.mutex);
      gBlockingTcurlState.workerEntered = false;
      gBlockingTcurlState.workerReleased = false;
    }
    stub_.reset(new Stub());
    stub_->set(tcurlGetConnection, BlockTcurlGetConnection);
    ASSERT_EQ(streamNotifyWorkerPoolInit(&gStreamMgmt.notifyWorkerPool, 1), TSDB_CODE_SUCCESS);
    poolInited_ = true;
  }

  void TearDown() override {
    DestroyPool();
    stub_.reset();
    tsStreamNotifyParamPoolSize = originalParamPoolSizeKb_;
    StreamNotifyTest::TearDown();
  }

  int32_t Enqueue(int64_t streamId, const char* triggerTableName = "queued_source") {
    const char*                           url = "ws://unused/block-worker";
    std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
    if (urls == nullptr) {
      return terrno;
    }
    char* urlPtr = const_cast<char*>(url);
    if (taosArrayPush(urls.get(), &urlPtr) == nullptr) {
      return terrno;
    }

    SStreamTask task = {};
    task.type = STREAM_TRIGGER_TASK;
    task.streamId = streamId;
    task.taskId = streamId + 1;

    SSTriggerCalcParam param = {};
    param.notifyType = STRIGGER_EVENT_WINDOW_OPEN;
    return streamSendNotifyContent(&task, "1.notify_blocked_worker_test", "result_table", triggerTableName,
                                   STREAM_TRIGGER_SESSION, 42, TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param, 1);
  }

  bool WaitForBlockedWorker() {
    std::unique_lock<std::mutex> lock(gBlockingTcurlState.mutex);
    return gBlockingTcurlState.entered.wait_for(lock, std::chrono::seconds(5),
                                                [] { return gBlockingTcurlState.workerEntered; });
  }

  void DestroyPool() {
    {
      std::lock_guard<std::mutex> lock(gBlockingTcurlState.mutex);
      gBlockingTcurlState.workerReleased = true;
    }
    gBlockingTcurlState.released.notify_all();
    if (poolInited_) {
      streamNotifyWorkerPoolDestroy(&gStreamMgmt.notifyWorkerPool);
      poolInited_ = false;
    }
  }

 private:
  std::unique_ptr<Stub> stub_;
  int32_t               originalParamPoolSizeKb_ = 0;
  bool                  poolInited_ = false;
};

class StreamNotifyDestroyLockTest : public StreamNotifyTest {
 protected:
  void SetUp() override {
    StreamNotifyTest::SetUp();
    originalParamPoolSizeKb_ = tsStreamNotifyParamPoolSize;
    tsStreamNotifyParamPoolSize = 10 * 1024;
    {
      std::lock_guard<std::mutex> lock(gBlockingTcurlState.mutex);
      gBlockingTcurlState.workerEntered = false;
      gBlockingTcurlState.workerReleased = false;
    }
    stub_.set(tcurlGetConnection, BlockTcurlGetConnection);
    ASSERT_EQ(streamNotifyWorkerPoolInit(&gStreamMgmt.notifyWorkerPool, 1),
              TSDB_CODE_SUCCESS);
  }

  void TearDown() override {
    ReleaseAndDestroyPool();
    tsStreamNotifyParamPoolSize = originalParamPoolSizeKb_;
    StreamNotifyTest::TearDown();
  }

  int32_t Enqueue(int64_t streamId) {
    const char*                           url = "ws://unused/destroy-lock";
    std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
    if (urls == nullptr) {
      return terrno;
    }
    char* urlPtr = const_cast<char*>(url);
    if (taosArrayPush(urls.get(), &urlPtr) == nullptr) {
      return terrno;
    }

    SStreamTask task = {};
    task.type = STREAM_TRIGGER_TASK;
    task.streamId = streamId;
    task.taskId = streamId + 1;
    SSTriggerCalcParam param = {};
    param.notifyType = STRIGGER_EVENT_WINDOW_OPEN;
    return streamSendNotifyContent(&task, "1.notify_destroy_lock_test",
                                   "result_table", "queued_source",
                                   STREAM_TRIGGER_SESSION, 42,
                                   TSDB_TIME_PRECISION_MILLI, urls.get(), 0,
                                   &param, 1);
  }

  bool WaitForBlockedWorker() {
    std::unique_lock<std::mutex> lock(gBlockingTcurlState.mutex);
    return gBlockingTcurlState.entered.wait_for(
        lock, std::chrono::seconds(5),
        [] { return gBlockingTcurlState.workerEntered; });
  }

  void ReleaseAndDestroyPool() {
    {
      std::lock_guard<std::mutex> lock(gBlockingTcurlState.mutex);
      gBlockingTcurlState.workerReleased = true;
    }
    gBlockingTcurlState.released.notify_all();
    streamNotifyWorkerPoolDestroy(&gStreamMgmt.notifyWorkerPool);
  }

 private:
  Stub   stub_;
  int32_t originalParamPoolSizeKb_ = 0;
};

struct PoolLockAttemptProbe {
  std::mutex              mutex;
  std::condition_variable changed;
  TdThreadMutex*          target = nullptr;
  std::thread::id         unregisterThread;
  std::thread::id         appendThread;
  bool                    unregisterAttempted = false;
  bool                    appendAttempted = false;
};

std::atomic<PoolLockAttemptProbe*> gPoolLockAttemptProbe{nullptr};

int32_t RecordPoolLockAttempt(TdThreadMutex* mutex) {
  PoolLockAttemptProbe* probe = gPoolLockAttemptProbe.load();
  if (probe != nullptr) {
    std::lock_guard<std::mutex> lock(probe->mutex);
    if (mutex == probe->target) {
      const std::thread::id threadId = std::this_thread::get_id();
      if (threadId == probe->unregisterThread) probe->unregisterAttempted = true;
      if (threadId == probe->appendThread) probe->appendAttempted = true;
      probe->changed.notify_all();
    }
  }
  int32_t code = pthread_mutex_lock(mutex);
  if (code != 0) {
    return (terrno = TAOS_SYSTEM_ERROR(code));
  }
  return code;
}

struct NotifyRetryState {
  std::mutex              mutex;
  std::condition_variable changed;
  std::atomic<int64_t>    nowMs{100000};
  SCURL                   connections[2] = {};
  std::vector<int64_t>    delivered[2];
  std::vector<std::string> deliveredNames[2];
  int32_t                 failures[2] = {};
  int32_t                 failingUrl = 1;
  int32_t                 failuresRemaining = 2;
  bool                    failSecondEvent = false;
  bool                    firstFailure = false;
  bool                    released = false;
  bool                    retryOverflow = false;
  bool                    stopping = false;
};

NotifyRetryState* gNotifyRetryState = nullptr;

// Fakes only the wall clock; the monotonic clock stays real.
int32_t NotifyRetryClock(int clockId, struct timespec* time) {
  int64_t nowNs = gNotifyRetryState->nowMs.load() * NANOSECOND_PER_MSEC;
  if (clockId != CLOCK_REALTIME) {
    nowNs = std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count();
  }
  time->tv_sec = static_cast<time_t>(nowNs / NANOSECOND_PER_SEC);
  time->tv_nsec = static_cast<long>(nowNs % NANOSECOND_PER_SEC);
  return 0;
}

void NotifyRetrySleep(int32_t milliseconds) { gNotifyRetryState->nowMs.fetch_add(milliseconds); }

int64_t NotifyRetryAfterMs(const char*) { return 0; }

int32_t NotifyRetryGetConnection(const char* url, SCURL** connection) {
  *connection = &gNotifyRetryState->connections[strstr(url, "second") != nullptr ? 1 : 0];
  return TSDB_CODE_SUCCESS;
}

int32_t NotifyRetryEnsureAlive(SCURL*) { return TSDB_CODE_SUCCESS; }

void NotifyRetryRemoveConnection(const char*) {}

int32_t NotifyRetrySendMessage(SCURL* connection, const void* buffer, size_t length, size_t) {
  NotifyRetryState&                   state = *gNotifyRetryState;
  const int32_t                       target = connection == &state.connections[0] ? 0 : 1;
  std::unique_ptr<cJSON, JsonDeleter> root(cJSON_ParseWithLength(static_cast<const char*>(buffer), length));
  cJSON*                              streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
  cJSON*                              stream = cJSON_GetArrayItem(streams, 0);
  cJSON*                              events = cJSON_GetObjectItemCaseSensitive(stream, "events");
  std::vector<int64_t>                starts;
  std::vector<std::string>            names;
  for (int32_t i = 0; i < cJSON_GetArraySize(events); ++i) {
    cJSON* start = cJSON_GetObjectItemCaseSensitive(cJSON_GetArrayItem(events, i), "windowStart");
    if (!cJSON_IsNumber(start)) return TSDB_CODE_FAILED;
    starts.push_back(static_cast<int64_t>(start->valuedouble));
    cJSON* name = cJSON_GetObjectItemCaseSensitive(cJSON_GetArrayItem(events, i), "triggerTableName");
    if (!cJSON_IsString(name)) return TSDB_CODE_FAILED;
    names.emplace_back(name->valuestring);
  }

  std::unique_lock<std::mutex> lock(state.mutex);
  bool                         fail = false;
  for (int64_t start : starts) {
    if (target == state.failingUrl && state.failuresRemaining != 0 &&
        (start == 1000 || (state.failSecondEvent && start == 3000))) {
      ++state.failures[start == 1000 ? 0 : 1];
      fail = true;
    }
  }
  if (fail) {
    state.firstFailure = true;
    state.retryOverflow = state.failures[0] > 32 || state.failures[1] > 32;
    state.changed.notify_all();
    state.changed.wait(lock, [&state] { return state.stopping || (state.released && !state.retryOverflow); });
    if (state.failuresRemaining > 0) --state.failuresRemaining;
    // Two transport attempts exhaust the worker budget, forcing a queue reschedule.
    state.nowMs.fetch_add(6000);
    return TSDB_CODE_FAILED;
  }
  state.delivered[target].insert(state.delivered[target].end(), starts.begin(), starts.end());
  state.deliveredNames[target].insert(state.deliveredNames[target].end(), names.begin(), names.end());
  state.changed.notify_all();
  return TSDB_CODE_SUCCESS;
}

class StreamNotifyRetryTest : public StreamNotifyTest {
 protected:
  void SetUp() override {
    StreamNotifyTest::SetUp();
    originalBatchIntervalMs_ = tsStreamNotifyBatchIntervalMs;
    tsStreamNotifyBatchIntervalMs = 0;
    gNotifyRetryState = &state_;
    for (SCURL& connection : state_.connections) {
      connection.pConn = reinterpret_cast<CURL*>(&connection);
    }
    stub_.set(taosClockGetTime, NotifyRetryClock);
    stub_.set(taosMsleep, NotifyRetrySleep);
    stub_.set(tcurlUrlRetryAfterMs, NotifyRetryAfterMs);
    stub_.set(tcurlGetConnection, NotifyRetryGetConnection);
    stub_.set(tcurlEnsureAlive, NotifyRetryEnsureAlive);
    stub_.set(tcurlRemoveConnection, NotifyRetryRemoveConnection);
    stub_.set(tcurlSendMessage, NotifyRetrySendMessage);
    ASSERT_EQ(streamNotifyWorkerPoolInit(&gStreamMgmt.notifyWorkerPool, 1), TSDB_CODE_SUCCESS);
  }

  void TearDown() override {
    {
      std::lock_guard<std::mutex> lock(state_.mutex);
      state_.stopping = true;
    }
    state_.changed.notify_all();
    streamNotifyWorkerPoolDestroy(&gStreamMgmt.notifyWorkerPool);
    tsStreamNotifyBatchIntervalMs = originalBatchIntervalMs_;
    StreamNotifyTest::TearDown();
  }

  int32_t Enqueue(int64_t start, int64_t groupId = 42, const char* triggerTableName = nullptr) {
    std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(2, sizeof(char*)));
    if (urls == nullptr) return terrno;
    const char* addresses[] = {"ws://unused/first", "ws://unused/second"};
    for (const char* address : addresses) {
      if (taosArrayPush(urls.get(), &address) == nullptr) return terrno;
    }
    SStreamTask task = {};
    task.type = STREAM_TRIGGER_TASK;
    task.streamId = 0x7128649969;
    SSTriggerCalcParam param = {};
    param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
    param.wstart = start;
    param.wend = start + 1000;
    return streamSendNotifyContent(&task, "1.notify_retry_test", "result_table", triggerTableName,
                                   STREAM_TRIGGER_SESSION, groupId, TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param,
                                   1);
  }

  bool WaitForFailure() {
    std::unique_lock<std::mutex> lock(state_.mutex);
    return state_.changed.wait_for(lock, std::chrono::seconds(5), [this] { return state_.firstFailure; });
  }

  bool FinishAndCheck(const std::vector<int64_t>& first, const std::vector<int64_t>& second) {
    std::unique_lock<std::mutex> lock(state_.mutex);
    state_.released = true;
    state_.changed.notify_all();
    bool finished = state_.changed.wait_for(lock, std::chrono::seconds(5), [this, &second] {
      const auto& delivered = state_.delivered[1];
      return state_.retryOverflow || std::find(delivered.begin(), delivered.end(), second.back()) != delivered.end();
    });
    EXPECT_FALSE(state_.retryOverflow);
    EXPECT_EQ(state_.delivered[0], first);
    EXPECT_EQ(state_.delivered[1], second);
    return finished && !state_.retryOverflow;
  }

  NotifyRetryState state_;

 private:
  int32_t originalBatchIntervalMs_ = 0;
  Stub    stub_;
};

// Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7128649969
TEST_F(StreamNotifyRetryTest, PartialDeliverySurvivesRequeueAndNewEvents) {
  ASSERT_EQ(Enqueue(1000), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForFailure());
  ASSERT_EQ(Enqueue(3000), TSDB_CODE_SUCCESS);
  ASSERT_EQ(Enqueue(5000, 84), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(FinishAndCheck({1000, 3000, 5000}, {1000, 3000, 5000}));
}

TEST_F(StreamNotifyRetryTest, TriggerNamesAreOwnedPerEventAcrossRetries) {
  char first[] = "sensor_\"a\\b";
  char second[] = "sensor_second";
  ASSERT_EQ(Enqueue(1000, 42, first), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForFailure());
  ASSERT_EQ(Enqueue(3000, 42, second), TSDB_CODE_SUCCESS);
  first[0] = 'X';
  second[0] = 'X';
  ASSERT_EQ(Enqueue(5000, 84), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(FinishAndCheck({1000, 3000, 5000}, {1000, 3000, 5000}));
  std::lock_guard<std::mutex>    lock(state_.mutex);
  const std::vector<std::string> expected = {"sensor_\"a\\b", "sensor_second", ""};
  EXPECT_EQ(state_.deliveredNames[0], expected);
  EXPECT_EQ(state_.deliveredNames[1], expected);
}

TEST_F(StreamNotifyRetryTest, RetryLimitSurvivesWorkerRequeue) {
  state_.failuresRemaining = -1;
  ASSERT_EQ(Enqueue(1000), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForFailure());
  ASSERT_EQ(Enqueue(3000), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(FinishAndCheck({1000, 3000}, {3000}));
}

TEST_F(StreamNotifyRetryTest, NewEventsKeepTheirOwnRetryBudget) {
  state_.failingUrl = 0;
  state_.failuresRemaining = -1;
  state_.failSecondEvent = true;
  ASSERT_EQ(Enqueue(1000), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForFailure());
  ASSERT_EQ(Enqueue(3000), TSDB_CODE_SUCCESS);
  ASSERT_EQ(Enqueue(5000, 84), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(FinishAndCheck({5000}, {5000}));
  std::lock_guard<std::mutex> lock(state_.mutex);
  EXPECT_EQ(state_.failures[0], 32);
  EXPECT_EQ(state_.failures[1], 32);
}

TEST(TcurlSendTest, SendFailureKeepsConnectionForMessageLevelRecovery) {
  Stub stub;
  stub.set(curl_ws_send, FailCurlWsSend);

  SCURL conn = {};
  conn.pConn = curl_easy_init();
  ASSERT_NE(conn.pConn, nullptr);
  CURL* originalConn = conn.pConn;
  conn.url = taosStrdup("ws://unused/send-failure");
  ASSERT_NE(conn.url, nullptr);

  const char payload[] = "payload";
  size_t     sent = 0;
  gCurlWsSendCalls = 0;
  EXPECT_EQ(tcurlSend(&conn, payload, sizeof(payload) - 1, &sent, sizeof(payload) - 1, CURLWS_TEXT | CURLWS_OFFSET,
                      taosGetMonoTimestampMs()),
            TSDB_CODE_FAILED);
  EXPECT_EQ(gCurlWsSendCalls, 1);
  EXPECT_EQ(sent, 0);
  EXPECT_EQ(conn.pConn, originalConn);

  if (conn.pConn != nullptr) {
    curl_easy_cleanup(conn.pConn);
    conn.pConn = nullptr;
  }
  taosMemoryFreeClear(conn.url);
}

TEST(TcurlSendTest, RetryAfterSocketBecomesWritable) {
  int sockets[2] = {-1, -1};
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);

  Stub wsSendStub;
  Stub getinfoStub;
  wsSendStub.set(curl_ws_send, RetryCurlWsSend);
  getinfoStub.set(curl_easy_getinfo, MockCurlEasyGetinfo);

  SCURL conn = {};
  conn.pConn = reinterpret_cast<CURL*>(1);
  conn.url = const_cast<char*>("ws://unused/retry");
  const char payload[] = "payload";
  size_t     sent = 0;
  gCurlWsSendCalls = 0;
  gCurlActiveSocket = sockets[0];

  EXPECT_EQ(tcurlSend(&conn, payload, sizeof(payload) - 1, &sent, sizeof(payload) - 1, CURLWS_TEXT | CURLWS_OFFSET,
                      taosGetMonoTimestampMs()),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(gCurlWsSendCalls, 2);
  EXPECT_EQ(sent, sizeof(payload) - 1);

  close(sockets[0]);
  close(sockets[1]);
  gCurlActiveSocket = CURL_SOCKET_BAD;
}

TEST(TcurlSendTest, MessageRetryAfterSocketBecomesWritable) {
  int sockets[2] = {-1, -1};
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);

  Stub wsSendStub;
  Stub getinfoStub;
  wsSendStub.set(curl_ws_send, RetryCurlWsSend);
  getinfoStub.set(curl_easy_getinfo, MockCurlEasyGetinfo);

  SCURL conn = {};
  conn.pConn = reinterpret_cast<CURL*>(1);
  conn.url = const_cast<char*>("ws://unused/message-retry");
  const char payload[] = "payload";
  gCurlWsSendCalls = 0;
  gCurlActiveSocket = sockets[0];

  EXPECT_EQ(tcurlSendMessage(&conn, payload, sizeof(payload) - 1, sizeof(payload) - 1), TSDB_CODE_SUCCESS);
  EXPECT_EQ(gCurlWsSendCalls, 2);

  close(sockets[0]);
  close(sockets[1]);
  gCurlActiveSocket = CURL_SOCKET_BAD;
}

TEST(TcurlSendTest, RetrySupportsSocketOutsideSelectFdSet) {
  struct rlimit originalLimit = {};
  ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &originalLimit), 0);
  bool limitRaised = false;
  if (originalLimit.rlim_cur <= FD_SETSIZE) {
    struct rlimit raisedLimit = originalLimit;
    raisedLimit.rlim_cur = std::min<rlim_t>(originalLimit.rlim_max, FD_SETSIZE + 1);
    if (raisedLimit.rlim_cur <= FD_SETSIZE) {
      GTEST_SKIP() << "hard file descriptor limit is too low";
    }
    ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &raisedLimit), 0);
    limitRaised = true;
  }

  int sockets[2] = {-1, -1};
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  int highSocket = fcntl(sockets[0], F_DUPFD, FD_SETSIZE);
  ASSERT_GE(highSocket, FD_SETSIZE);
  close(sockets[0]);

  Stub wsSendStub;
  Stub getinfoStub;
  wsSendStub.set(curl_ws_send, RetryCurlWsSend);
  getinfoStub.set(curl_easy_getinfo, MockCurlEasyGetinfo);

  SCURL conn = {};
  conn.pConn = reinterpret_cast<CURL*>(1);
  conn.url = const_cast<char*>("ws://unused/high-fd-retry");
  const char payload[] = "payload";
  size_t     sent = 0;
  gCurlWsSendCalls = 0;
  gCurlActiveSocket = highSocket;

  EXPECT_EQ(tcurlSend(&conn, payload, sizeof(payload) - 1, &sent, sizeof(payload) - 1, CURLWS_TEXT | CURLWS_OFFSET,
                      taosGetMonoTimestampMs()),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(gCurlWsSendCalls, 2);

  close(highSocket);
  close(sockets[1]);
  if (limitRaised) {
    EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &originalLimit), 0);
  }
  gCurlActiveSocket = CURL_SOCKET_BAD;
}

TEST(TcurlSendTest, ExpiredMessageDeadlineStopsRetry) {
  int sockets[2] = {-1, -1};
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);

  Stub wsSendStub;
  Stub getinfoStub;
  wsSendStub.set(curl_ws_send, RetryCurlWsSend);
  getinfoStub.set(curl_easy_getinfo, MockCurlEasyGetinfo);

  SCURL conn = {};
  conn.pConn = reinterpret_cast<CURL*>(1);
  conn.url = const_cast<char*>("ws://unused/expired-retry");
  const char payload[] = "payload";
  size_t     sent = 0;
  gCurlWsSendCalls = 0;
  gCurlActiveSocket = sockets[0];

  int64_t sendStartMonoMs = taosGetMonoTimestampMs() - 11000;
  EXPECT_EQ(tcurlSend(&conn, payload, sizeof(payload) - 1, &sent, sizeof(payload) - 1, CURLWS_TEXT | CURLWS_OFFSET,
                      sendStartMonoMs),
            TSDB_CODE_FAILED);
  EXPECT_EQ(gCurlWsSendCalls, 1);

  close(sockets[0]);
  close(sockets[1]);
  gCurlActiveSocket = CURL_SOCKET_BAD;
}

TEST(TcurlSendTest, PartialProgressBeforeAgainIsReportedToCaller) {
  Stub stub;
  stub.set(curl_ws_send, PartiallySendBeforeAgain);

  SCURL conn = {};
  conn.pConn = reinterpret_cast<CURL*>(1);
  conn.url = const_cast<char*>("ws://unused/partial-progress");
  const char payload[] = "payload";
  size_t     sent = 0;
  gCurlWsSendCalls = 0;

  EXPECT_EQ(tcurlSend(&conn, payload, sizeof(payload) - 1, &sent, sizeof(payload) - 1, CURLWS_TEXT | CURLWS_OFFSET,
                      taosGetMonoTimestampMs()),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(gCurlWsSendCalls, 1);
  EXPECT_EQ(sent, sizeof(payload) - 2);
}

TEST_F(StreamNotifyTest, SmallNotificationUsesOneFinalTextFrame) {
  LoopbackWebSocketServer server;
  ASSERT_TRUE(server.Start()) << server.Error();

  std::string                           url = server.Url();
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  const std::string payload = "small-notification";
  std::string       extraContent = "{\"payload\":\"" + payload + "\"}";

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0x1234;
  task.taskId = 0x5678;

  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 2000;
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.extraNotifyContent = const_cast<char*>(extraContent.c_str());

  ASSERT_EQ(streamSendNotifyContent(&task, "1.notify_single_frame_test", "result_table", NULL, STREAM_TRIGGER_COUNT, 42,
                                    TSDB_TIME_PRECISION_MILLI, urls.get(), NOTIFY_ON_FAILURE_PAUSE, &param, 1),
            TSDB_CODE_SUCCESS);
  server.Wait();
  ASSERT_TRUE(server.Error().empty()) << server.Error();

  const std::vector<WebSocketFrame>& frames = server.Frames();
  ASSERT_EQ(frames.size(), 1);
  EXPECT_TRUE(frames[0].fin);
  EXPECT_EQ(frames[0].opcode, 0x1);
  EXPECT_TRUE(frames[0].masked);
  EXPECT_LE(frames[0].payload.size(), kFramePayloadBytes);

  std::unique_ptr<cJSON, JsonDeleter> root(cJSON_ParseWithLength(frames[0].payload.data(), frames[0].payload.size()));
  ASSERT_NE(root, nullptr);
  cJSON* streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
  ASSERT_TRUE(cJSON_IsArray(streams));
  cJSON* stream = cJSON_GetArrayItem(streams, 0);
  ASSERT_TRUE(cJSON_IsObject(stream));
  cJSON* events = cJSON_GetObjectItemCaseSensitive(stream, "events");
  ASSERT_TRUE(cJSON_IsArray(events));
  cJSON* event = cJSON_GetArrayItem(events, 0);
  ASSERT_TRUE(cJSON_IsObject(event));
  cJSON* receivedPayload = cJSON_GetObjectItemCaseSensitive(event, "payload");
  ASSERT_TRUE(cJSON_IsString(receivedPayload));
  EXPECT_EQ(std::string(receivedPayload->valuestring), payload);
  cJSON* triggerTableName = cJSON_GetObjectItemCaseSensitive(event, "triggerTableName");
  ASSERT_TRUE(cJSON_IsString(triggerTableName));
  EXPECT_STREQ(triggerTableName->valuestring, "");
}

TEST_F(StreamNotifyTest, ShortWritesContinueWithinEachFrame) {
  Stub stub;
  stub.set(tcurlConnect, MockTcurlConnect);
  stub.set(tcurlSend, MockTcurlSend);
  gTcurlSendState = {};

  std::string                           url = "ws://unused/short-write";
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  std::string payload(kFramePayloadBytes + 37, 'a');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>('a' + i % 26);
  }
  std::string extraContent = "{\"payload\":\"" + payload + "\"}";

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0x1234;
  task.taskId = 0x5678;

  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 2000;
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.extraNotifyContent = const_cast<char*>(extraContent.c_str());

  ASSERT_EQ(streamSendNotifyContent(&task, "1.notify_short_write_test", "result_table", NULL, STREAM_TRIGGER_COUNT, 42,
                                    TSDB_TIME_PRECISION_MILLI, urls.get(), NOTIFY_ON_FAILURE_PAUSE, &param, 1),
            TSDB_CODE_SUCCESS);

  EXPECT_EQ(gTcurlSendState.connectCalls, 1);
  ASSERT_EQ(gTcurlSendState.calls.size(), 4);
  const size_t finalFrameSize = gTcurlSendState.payload.size() - kFramePayloadBytes;
  ASSERT_GT(finalFrameSize, 1);
  ASSERT_LE(finalFrameSize, kFramePayloadBytes);

  const unsigned int continuedFlags = CURLWS_TEXT | CURLWS_OFFSET | CURLWS_CONT;
  const unsigned int finalFlags = CURLWS_TEXT | CURLWS_OFFSET;
  EXPECT_EQ(gTcurlSendState.calls[0].requested, kFramePayloadBytes);
  EXPECT_EQ(gTcurlSendState.calls[0].sent, kFramePayloadBytes - 1);
  EXPECT_EQ(gTcurlSendState.calls[0].fragsize, kFramePayloadBytes);
  EXPECT_EQ(gTcurlSendState.calls[0].flags, continuedFlags);
  EXPECT_EQ(gTcurlSendState.calls[1].requested, 1);
  EXPECT_EQ(gTcurlSendState.calls[1].sent, 1);
  EXPECT_EQ(gTcurlSendState.calls[1].fragsize, 0);
  EXPECT_EQ(gTcurlSendState.calls[1].flags, continuedFlags);
  EXPECT_EQ(gTcurlSendState.calls[2].requested, finalFrameSize);
  EXPECT_EQ(gTcurlSendState.calls[2].sent, finalFrameSize - 1);
  EXPECT_EQ(gTcurlSendState.calls[2].fragsize, finalFrameSize);
  EXPECT_EQ(gTcurlSendState.calls[2].flags, finalFlags);
  EXPECT_EQ(gTcurlSendState.calls[3].requested, 1);
  EXPECT_EQ(gTcurlSendState.calls[3].sent, 1);
  EXPECT_EQ(gTcurlSendState.calls[3].fragsize, 0);
  EXPECT_EQ(gTcurlSendState.calls[3].flags, finalFlags);

  std::unique_ptr<cJSON, JsonDeleter> root(
      cJSON_ParseWithLength(gTcurlSendState.payload.data(), gTcurlSendState.payload.size()));
  ASSERT_NE(root, nullptr);
  cJSON* streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
  ASSERT_TRUE(cJSON_IsArray(streams));
  cJSON* stream = cJSON_GetArrayItem(streams, 0);
  ASSERT_TRUE(cJSON_IsObject(stream));
  cJSON* events = cJSON_GetObjectItemCaseSensitive(stream, "events");
  ASSERT_TRUE(cJSON_IsArray(events));
  cJSON* event = cJSON_GetArrayItem(events, 0);
  ASSERT_TRUE(cJSON_IsObject(event));
  cJSON* receivedPayload = cJSON_GetObjectItemCaseSensitive(event, "payload");
  ASSERT_TRUE(cJSON_IsString(receivedPayload));
  EXPECT_EQ(std::string(receivedPayload->valuestring), payload);
}

TEST(TcurlWebSocketDeathTest, BackpressureRetrySendsCompleteFrame) {
  // The unpatched curl 8.11.1 encoder spins while retrying the last byte.
  // Bound the child so this regression fails instead of hanging the suite.
  ASSERT_EXIT(
      {
        alarm(10);
        int result = ([]() {
          LoopbackWebSocketServer server;
          if (!server.Start()) return 1;
          std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> connection(curl_easy_init(), curl_easy_cleanup);
          if (!connection) return 2;
          std::string url = server.Url();
          if (curl_easy_setopt(connection.get(), CURLOPT_URL, url.c_str()) != CURLE_OK ||
              curl_easy_setopt(connection.get(), CURLOPT_CONNECT_ONLY, 2L) != CURLE_OK ||
              curl_easy_setopt(connection.get(), CURLOPT_NOPROXY, "*") != CURLE_OK ||
              curl_easy_perform(connection.get()) != CURLE_OK) {
            return 3;
          }

          std::string payload(1024, 'a');
          size_t      sent = 0;
          {
            Stub stub;
            stub.set(Curl_senddata, BlockCurlSocketSend);
            if (curl_ws_send(connection.get(), payload.data(), payload.size(), &sent, payload.size(),
                             CURLWS_TEXT | CURLWS_OFFSET) != CURLE_AGAIN) {
              return 4;
            }
          }
          size_t totalSent = sent;
          for (int attempt = 0; totalSent < payload.size() && attempt < 10; ++attempt) {
            sent = 0;
            CURLcode code = curl_ws_send(connection.get(), payload.data() + totalSent, payload.size() - totalSent,
                                         &sent, 0, CURLWS_TEXT | CURLWS_OFFSET);
            if (code != CURLE_OK && code != CURLE_AGAIN) return 5;
            totalSent += sent;
          }
          if (totalSent != payload.size()) return 6;
          server.Wait();
          if (!server.Error().empty() || server.Frames().size() != 1) return 7;
          const WebSocketFrame& frame = server.Frames()[0];
          return frame.fin && frame.opcode == 1 && frame.masked && frame.payload == payload ? 0 : 8;
        }());
        _exit(result);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_F(StreamNotifyTest, LargeNotificationIsFragmentedWithoutChangingMessage) {
  LoopbackWebSocketServer server;
  ASSERT_TRUE(server.Start()) << server.Error();

  std::string                           url = server.Url();
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  std::string payload(kTestPayloadBytes, 'a');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>('a' + i % 26);
  }
  std::string extraContent = "{\"payload\":\"" + payload + "\"}";

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0x1234;
  task.taskId = 0x5678;

  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 2000;
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.extraNotifyContent = const_cast<char*>(extraContent.c_str());

  ASSERT_EQ(streamSendNotifyContent(&task, "1.notify_frame_test", "result_table", NULL, STREAM_TRIGGER_COUNT, 42,
                                    TSDB_TIME_PRECISION_MILLI, urls.get(), NOTIFY_ON_FAILURE_PAUSE, &param, 1),
            TSDB_CODE_SUCCESS);
  server.Wait();
  ASSERT_TRUE(server.Error().empty()) << server.Error();

  const std::vector<WebSocketFrame>& frames = server.Frames();
  ASSERT_FALSE(frames.empty());

  std::string message;
  for (const WebSocketFrame& frame : frames) {
    EXPECT_TRUE(frame.masked);
    EXPECT_LE(frame.payload.size(), kFramePayloadBytes);
    message += frame.payload;
  }

  const size_t expectedFrameCount = (message.size() + kFramePayloadBytes - 1) / kFramePayloadBytes;
  EXPECT_EQ(frames.size(), expectedFrameCount);
  size_t offset = 0;
  for (size_t i = 0; i < frames.size(); ++i) {
    EXPECT_EQ(frames[i].opcode, i == 0 ? 0x1 : 0x0);
    EXPECT_EQ(frames[i].fin, i + 1 == frames.size());
    size_t expectedPayload = std::min(kFramePayloadBytes, message.size() - offset);
    EXPECT_EQ(frames[i].payload.size(), expectedPayload);
    offset += frames[i].payload.size();
  }
  EXPECT_EQ(offset, message.size());

  std::unique_ptr<cJSON, JsonDeleter> root(cJSON_ParseWithLength(message.data(), message.size()));
  ASSERT_NE(root, nullptr);
  cJSON* streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
  ASSERT_TRUE(cJSON_IsArray(streams));
  cJSON* stream = cJSON_GetArrayItem(streams, 0);
  ASSERT_TRUE(cJSON_IsObject(stream));
  cJSON* streamName = cJSON_GetObjectItemCaseSensitive(stream, "streamName");
  ASSERT_TRUE(cJSON_IsString(streamName));
  EXPECT_STREQ(streamName->valuestring, "notify_frame_test");
  cJSON* events = cJSON_GetObjectItemCaseSensitive(stream, "events");
  ASSERT_TRUE(cJSON_IsArray(events));
  cJSON* event = cJSON_GetArrayItem(events, 0);
  ASSERT_TRUE(cJSON_IsObject(event));
  cJSON* receivedPayload = cJSON_GetObjectItemCaseSensitive(event, "payload");
  ASSERT_TRUE(cJSON_IsString(receivedPayload));
  EXPECT_EQ(std::string(receivedPayload->valuestring), payload);
}

TEST_F(StreamNotifyAsyncTest, LargeNotificationIsFragmentedWithoutChangingMessage) {
  LoopbackWebSocketServer server;
  ASSERT_TRUE(server.Start()) << server.Error();

  std::string                           url = server.Url();
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  std::string payload(kTestPayloadBytes, 'a');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>('a' + i % 26);
  }
  std::string extraContent = "{\"payload\":\"" + payload + "\"}";

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0x9abc;
  task.taskId = 0xdef0;

  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 2000;
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.extraNotifyContent = const_cast<char*>(extraContent.c_str());

  ASSERT_EQ(streamSendNotifyContent(&task, "1.notify_async_frame_test", "result_table", NULL, STREAM_TRIGGER_COUNT, 42,
                                    TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param, 1),
            TSDB_CODE_SUCCESS);
  server.Wait();
  ASSERT_TRUE(server.Error().empty()) << server.Error();

  const std::vector<WebSocketFrame>& frames = server.Frames();
  ASSERT_GT(frames.size(), 1);

  std::string message;
  for (size_t i = 0; i < frames.size(); ++i) {
    EXPECT_TRUE(frames[i].masked);
    EXPECT_LE(frames[i].payload.size(), kFramePayloadBytes);
    EXPECT_EQ(frames[i].opcode, i == 0 ? 0x1 : 0x0);
    EXPECT_EQ(frames[i].fin, i + 1 == frames.size());
    message += frames[i].payload;
  }

  std::unique_ptr<cJSON, JsonDeleter> root(cJSON_ParseWithLength(message.data(), message.size()));
  ASSERT_NE(root, nullptr);
  cJSON* streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
  ASSERT_TRUE(cJSON_IsArray(streams));
  cJSON* stream = cJSON_GetArrayItem(streams, 0);
  ASSERT_TRUE(cJSON_IsObject(stream));
  cJSON* events = cJSON_GetObjectItemCaseSensitive(stream, "events");
  ASSERT_TRUE(cJSON_IsArray(events));
  cJSON* event = cJSON_GetArrayItem(events, 0);
  ASSERT_TRUE(cJSON_IsObject(event));
  cJSON* receivedPayload = cJSON_GetObjectItemCaseSensitive(event, "payload");
  ASSERT_TRUE(cJSON_IsString(receivedPayload));
  EXPECT_EQ(std::string(receivedPayload->valuestring), payload);
}

TEST_F(StreamNotifyAsyncTest, DropResultReportsQueueAcceptanceBeforeNetworkDelivery) {
  Stub stub;
  stub.set(tcurlConnect, RejectDirectTcurlConnect);

  std::string                           url = "ws://unused/queue-acceptance";
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0xa123;
  task.taskId = 0xb456;

  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_OPEN;

  bool attempted = false;
  bool accepted = false;
  EXPECT_EQ(streamSendNotifyContentWithResult(&task, "1.notify_queue_acceptance_test", "result_table", NULL,
                                              STREAM_TRIGGER_SESSION, 42, TSDB_TIME_PRECISION_MILLI, urls.get(), 0,
                                              &param, 1, &attempted, &accepted),
            TSDB_CODE_SUCCESS);
  EXPECT_TRUE(attempted);
  EXPECT_TRUE(accepted);
}

TEST_F(StreamNotifyAsyncTest, DestroyingQueueWithZeroStreamIdDoesNotCrash) {
  Stub stub;
  stub.set(tcurlConnect, MockTcurlConnect);
  stub.set(tcurlSend, MockTcurlSend);
  gTcurlSendState = {};

  std::string                           url = "ws://unused/zero-stream-id";
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0;
  task.taskId = 0x5678;

  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 2000;
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.extraNotifyContent = const_cast<char*>("{\"payload\":\"zero-stream-id\"}");

  ASSERT_EQ(streamSendNotifyContent(&task, "0.notify_zero_stream_id_test", "result_table", NULL, STREAM_TRIGGER_COUNT,
                                    42, TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param, 1),
            TSDB_CODE_SUCCESS);
}

TEST_F(StreamNotifyBlockedWorkerTest, DroppedPushKeepsRowsEligibleForPersistenceAccounting) {
  constexpr int64_t streamId = 0x1235;
  ASSERT_EQ(Enqueue(streamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());
  const int64_t capacity = gStreamMgmt.notifyWorkerPool.paramPool.capacity;
  for (int64_t index = 1; index < capacity; ++index) {
    ASSERT_EQ(Enqueue(streamId), TSDB_CODE_SUCCESS);
  }

  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  tstrncpy(openParam.streamName, "d.s", sizeof(openParam.streamName));
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  tstrncpy(openParam.target.ctbName, "stream_notifications_result", sizeof(openParam.target.ctbName));
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  const char* url = "ws://unused/block-worker";
  ASSERT_NE(taosArrayPush(urls.get(), &url), nullptr);

  SStreamRunnerTask runner = {};
  runner.task.type = STREAM_RUNNER_TASK;
  runner.task.streamId = streamId;
  runner.notification.calcNotifyOnly = true;
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &runner.task.persistNotify), TSDB_CODE_SUCCESS);
  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.notifyResultRows = 3;
  SStreamNotifyPersistRound* round = nullptr;
  bool accepted = false;
  EXPECT_EQ(streamSendNotifyContentInRound(&runner.task, &round, "1.d.s", "", "", STREAM_TRIGGER_SESSION, 42,
                                            TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param, 1, nullptr, &accepted),
            TSDB_CODE_SUCCESS);
  EXPECT_FALSE(accepted);
  EXPECT_EQ(streamFinishNotifyRound(&runner.task, &round), 3u);
  EXPECT_EQ(sink.rows.size(), 1u);
  EXPECT_EQ(streamNotifyPersistClose(&runner.task.persistNotify, false), TSDB_CODE_SUCCESS);
  streamNotifyQueueUnregister(streamId);
  DestroyPool();
}

TEST_F(StreamNotifyBlockedWorkerTest, BorrowedHashNodeDoesNotAccessUnregisteredQueueDuringShutdown) {
  constexpr int64_t streamId = 0x1234;
  ASSERT_EQ(Enqueue(streamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());

  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  taosThreadMutexLock(&pPool->mapLock);
  void* pIter = taosHashIterate(pPool->queueMap, nullptr);
  taosThreadMutexUnlock(&pPool->mapLock);
  ASSERT_NE(pIter, nullptr);

  streamNotifyQueueUnregister(streamId);
  EXPECT_EQ(taosHashGetSize(pPool->queueMap), 1);
  DestroyPool();
}

TEST_F(StreamNotifyBlockedWorkerTest, ReclaimingParamReleasesQueueMapIterator) {
  constexpr int64_t blockedStreamId = 0x2000;
  ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());

  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  const int64_t            poolCapacity = pPool->paramPool.capacity;
  ASSERT_GE(poolCapacity, 4);

  for (int64_t i = 1; i <= poolCapacity; ++i) {
    ASSERT_EQ(Enqueue(blockedStreamId + i), TSDB_CODE_SUCCESS);
  }
  for (int64_t i = 1; i <= poolCapacity; ++i) {
    streamNotifyQueueUnregister(blockedStreamId + i);
  }

  EXPECT_EQ(taosHashGetSize(pPool->queueMap), 1);
  streamNotifyQueueUnregister(blockedStreamId);
  DestroyPool();
}

TEST_F(StreamNotifyBlockedWorkerTest, ReplacingOldestItemTransfersItsTriggerName) {
  const int64_t blockedStreamId = 0x3000;
  const int64_t pendingStreamId = 0x3001;
  ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());
  SStreamNotifyWorkerPool* pool = &gStreamMgmt.notifyWorkerPool;
  const int64_t            capacity = pool->paramPool.capacity;
  EXPECT_EQ(capacity, (std::max)(int64_t{4}, int64_t{1024} / pool->paramPool.nodeSize));
  for (int64_t i = 1; i < capacity; ++i) {
    ASSERT_EQ(Enqueue(pendingStreamId, "old_source"), TSDB_CODE_SUCCESS);
  }
  char name[] = "replacement_source";
  ASSERT_EQ(Enqueue(pendingStreamId, name), TSDB_CODE_SUCCESS);
  name[0] = 'X';
  auto** queue =
      static_cast<SStreamNotifyQueue**>(taosHashGet(pool->queueMap, &pendingStreamId, sizeof(pendingStreamId)));
  ASSERT_NE(queue, nullptr);
  EXPECT_EQ((*queue)->paramList.neles, capacity - 1);
  EXPECT_EQ(pool->paramPool.capacity, capacity);
  auto* head = static_cast<SStreamNotifyPendingItem*>(taosObjListGetHead(&(*queue)->paramList));
  ASSERT_NE(head, nullptr);
  ASSERT_NE(head->triggerTableName, nullptr);
  EXPECT_STREQ(head->triggerTableName, "replacement_source");
  streamNotifyQueueUnregister(pendingStreamId);
  streamNotifyQueueUnregister(blockedStreamId);
  DestroyPool();
}

TEST_F(StreamNotifyDestroyLockTest,
       QueueDestroyAndCapacityGrowthSerializeOnPoolLock) {
  constexpr int64_t blockedStreamId = 0x4000;
  constexpr int64_t unregisterStreamId = 0x4001;
  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;

  const int64_t poolCapacity = pPool->paramPool.capacity;
  ASSERT_EQ(poolCapacity, 256);
  ASSERT_GT(pPool->paramPool.dataCapacity, poolCapacity);
  void* originalData = pPool->paramPool.pData;

  ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());
  // Keep the blocked stream as the retained queue with 255 pending items, then
  // occupy the final slot with a queue that will be unregistered.
  for (int64_t i = 1; i < poolCapacity - 1; ++i) {
    ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(Enqueue(unregisterStreamId), TSDB_CODE_SUCCESS);
  ASSERT_EQ(pPool->paramPool.size, poolCapacity);
  ASSERT_EQ(pPool->paramPool.freeHeadIdx, TOBJPOOL_INVALID_IDX);

  PoolLockAttemptProbe probe;
  probe.target = &pPool->poolLock;
  gPoolLockAttemptProbe.store(&probe);
  std::atomic<bool>    unregisterDone{false};
  std::atomic<int32_t> firstAppendCode{-1};
  std::atomic<int32_t> secondAppendCode{-1};

  taosThreadMutexLock(&pPool->poolLock);
  {
    Stub lockStub;
    lockStub.set(taosThreadMutexLock, RecordPoolLockAttempt);
    std::thread unregisterThread([&] {
      {
        std::lock_guard<std::mutex> lock(probe.mutex);
        probe.unregisterThread = std::this_thread::get_id();
      }
      streamNotifyQueueUnregister(unregisterStreamId);
      unregisterDone.store(true);
    });
    std::thread appendThread([&] {
      {
        std::lock_guard<std::mutex> lock(probe.mutex);
        probe.appendThread = std::this_thread::get_id();
      }
      firstAppendCode.store(Enqueue(blockedStreamId));
      secondAppendCode.store(Enqueue(blockedStreamId));
    });

    bool bothAttempted = false;
    {
      std::unique_lock<std::mutex> lock(probe.mutex);
      bothAttempted = probe.changed.wait_for(
          lock, std::chrono::seconds(5),
          [&] { return probe.unregisterAttempted && probe.appendAttempted; });
    }
    if (bothAttempted) {
      EXPECT_FALSE(unregisterDone.load());
      EXPECT_EQ(firstAppendCode.load(), -1);
    }
    taosThreadMutexUnlock(&pPool->poolLock);
    unregisterThread.join();
    appendThread.join();
    gPoolLockAttemptProbe.store(nullptr);
    if (!bothAttempted) {
      ADD_FAILURE() << "threads did not both contend on poolLock";
    }
  }

  EXPECT_TRUE(unregisterDone.load());
  EXPECT_EQ(firstAppendCode.load(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(secondAppendCode.load(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pPool->paramPool.pData, originalData);
  EXPECT_GT(pPool->paramPool.capacity, poolCapacity);
  EXPECT_EQ(pPool->paramPool.size, poolCapacity + 1);
  EXPECT_EQ(taosHashGetSize(pPool->queueMap), 1);
  EXPECT_EQ(taosHashGet(pPool->queueMap, &unregisterStreamId,
                        sizeof(unregisterStreamId)),
            nullptr);
  auto** retained = static_cast<SStreamNotifyQueue**>(
      taosHashGet(pPool->queueMap, &blockedStreamId, sizeof(blockedStreamId)));
  ASSERT_NE(retained, nullptr);
  EXPECT_EQ((*retained)->paramList.neles, poolCapacity + 1);

  streamNotifyQueueUnregister(blockedStreamId);
}

TEST_F(StreamNotifyDestroyLockTest, ParamPoolGrowthLinksBoundedSlotBatch) {
  constexpr int64_t blockedStreamId = 0x5000;
  constexpr int64_t totalEnqueues = 513;
  constexpr int64_t growStep = 256;
  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  const int64_t initialCapacity = pPool->paramPool.capacity;
  void* originalData = pPool->paramPool.pData;
  ASSERT_EQ(initialCapacity, 256);

  ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForBlockedWorker());
  ASSERT_EQ(pPool->paramPool.size, 1);
  for (int64_t i = 1; i < totalEnqueues; ++i) {
    const int64_t beforeSize = pPool->paramPool.size;
    const int64_t beforeCapacity = pPool->paramPool.capacity;
    ASSERT_EQ(Enqueue(blockedStreamId), TSDB_CODE_SUCCESS);
    ASSERT_EQ(pPool->paramPool.size, beforeSize + 1) << "enqueue " << i + 1;
    EXPECT_LE(pPool->paramPool.capacity - beforeCapacity, growStep);
    if (i == growStep) {
      EXPECT_EQ(pPool->paramPool.capacity, initialCapacity + growStep);
    } else if (i == 2 * growStep) {
      EXPECT_EQ(pPool->paramPool.capacity, initialCapacity + 2 * growStep);
    }
  }

  EXPECT_EQ(pPool->paramPool.pData, originalData);
  EXPECT_EQ(pPool->paramPool.capacity, initialCapacity + 2 * growStep);
  ASSERT_EQ(pPool->paramPool.size, totalEnqueues);
  streamNotifyQueueUnregister(blockedStreamId);
}

TEST(StreamNotifyNameTest, CopiesCountedNameAndClearsIneligibleOrMissingNames) {
  std::unique_ptr<SArray, ArrayDeleter> values(taosArrayInit(1, sizeof(SStreamGroupValue)));
  ASSERT_NE(values, nullptr);
  char              source[] = {'v', 't', '_', '1'};  // Group values need not have a trailing NUL.
  SStreamGroupValue value = {};
  value.isTbname = true;
  value.data.type = TSDB_DATA_TYPE_VARCHAR;
  value.data.pData = reinterpret_cast<uint8_t*>(source);
  value.data.nData = sizeof(source);
  ASSERT_NE(taosArrayPush(values.get(), &value), nullptr);
  char name[TSDB_TABLE_NAME_LEN] = "stale";
  EXPECT_EQ(streamGetNotifyTriggerTableName(true, values.get(), name, sizeof(name)), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(name, "vt_1");
  char exact[5] = {};
  EXPECT_EQ(streamGetNotifyTriggerTableName(true, values.get(), exact, sizeof(exact)), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(exact, "vt_1");
  char shortName[4] = "old";
  EXPECT_EQ(streamGetNotifyTriggerTableName(true, values.get(), shortName, sizeof(shortName)), TSDB_CODE_INVALID_PARA);
  EXPECT_STREQ(shortName, "");
  EXPECT_EQ(streamGetNotifyTriggerTableName(false, values.get(), name, sizeof(name)), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(name, "");
  EXPECT_EQ(streamGetNotifyTriggerTableName(true, nullptr, name, sizeof(name)), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(name, "");
  auto* stored = static_cast<SStreamGroupValue*>(taosArrayGet(values.get(), 0));
  stored->isNull = true;
  EXPECT_EQ(streamGetNotifyTriggerTableName(true, values.get(), name, sizeof(name)), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(name, "");
}

TEST(StreamNotifyNameTest, DisplayNameRemovesOnlyTheAccountPrefix) {
  EXPECT_STREQ(streamNotifyNameWithoutAccount("1.db.stream"), "db.stream");
  EXPECT_STREQ(streamNotifyNameWithoutAccount("db.stream"), "stream");
  EXPECT_STREQ(streamNotifyNameWithoutAccount("stream"), "stream");
  EXPECT_EQ(streamNotifyNameWithoutAccount(nullptr), nullptr);
}

TEST_F(StreamNotifyTest, GroupedNotificationsKeepGidTbnameWindowAndLineage) {
  Stub stub;
  stub.set(tcurlConnect, MockTcurlConnect);
  stub.set(tcurlSend, MockTcurlSend);

  std::string                           url = "ws://unused/grouped-notify";
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  char* urlPtr = const_cast<char*>(url.c_str());
  ASSERT_NE(taosArrayPush(urls.get(), &urlPtr), nullptr);

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = 0x1234;
  task.taskId = 0x5678;

  const int64_t gids[] = {202, 101, 303};
  const char*   triggerNames[] = {nullptr, "", "virtual_\"a\\b"};
  for (int32_t i = 0; i < 3; ++i) {
    SCOPED_TRACE(i);
    SWindowLineage lineage = {};
    lineage.pScopes = taosArrayInit(1, sizeof(SScopeInstanceId));
    ASSERT_NE(lineage.pScopes, nullptr);
    SScopeInstanceId scope = {};
    scope.layerIndex = 0;
    scope.triggerType = WINDOW_TYPE_INTERVAL;
    scope.openingTs = 1000 + i;
    scope.nativeDiscriminator = 700 + i;
    ASSERT_NE(taosArrayPush(lineage.pScopes, &scope), nullptr);

    const TSKEY   leafStart = 2000 + i;
    const int32_t windowIndex = 10 + i;
    char          triggerId[STREAM_NESTED_TRIGGER_ID_LEN] = {0};
    ASSERT_EQ(stBuildNestedTriggerId(gids[i], &lineage, leafStart, windowIndex, triggerId), TSDB_CODE_SUCCESS);

    const std::string  tableName = "group_" + std::to_string(gids[i]);
    const std::string  lineageMarker = "lineage-" + std::to_string(i);
    const std::string  extraContent = "{\"lineageMarker\":\"" + lineageMarker + "\"}";
    SSTriggerCalcParam param = {};
    param.wstart = leafStart;
    param.wend = leafStart + 99;
    param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
    param.extraNotifyContent = const_cast<char*>(extraContent.c_str());
    const char* triggerIds[] = {triggerId};
    gTcurlSendState = {};

    ASSERT_EQ(streamSendNestedResultNotifyContent(&task, "1.grouped_notify", tableName.c_str(), triggerNames[i],
                                                  STREAM_TRIGGER_COUNT, gids[i], urls.get(), 0, &param, triggerIds, 1,
                                                  nullptr, nullptr),
              TSDB_CODE_SUCCESS);

    std::unique_ptr<cJSON, JsonDeleter> root(
        cJSON_ParseWithLength(gTcurlSendState.payload.data(), gTcurlSendState.payload.size()));
    ASSERT_NE(root, nullptr);
    cJSON* streams = cJSON_GetObjectItemCaseSensitive(root.get(), "streams");
    cJSON* stream = cJSON_IsArray(streams) ? cJSON_GetArrayItem(streams, 0) : nullptr;
    cJSON* events = cJSON_IsObject(stream) ? cJSON_GetObjectItemCaseSensitive(stream, "events") : nullptr;
    cJSON* event = cJSON_IsArray(events) ? cJSON_GetArrayItem(events, 0) : nullptr;
    ASSERT_TRUE(cJSON_IsObject(event));
    cJSON* groupId = cJSON_GetObjectItemCaseSensitive(event, "groupId");
    cJSON* receivedTableName = cJSON_GetObjectItemCaseSensitive(event, "tableName");
    cJSON* triggerTableName = cJSON_GetObjectItemCaseSensitive(event, "triggerTableName");
    cJSON* windowStart = cJSON_GetObjectItemCaseSensitive(event, "windowStart");
    cJSON* windowEnd = cJSON_GetObjectItemCaseSensitive(event, "windowEnd");
    cJSON* receivedTriggerId = cJSON_GetObjectItemCaseSensitive(event, "triggerId");
    cJSON* receivedLineageMarker = cJSON_GetObjectItemCaseSensitive(event, "lineageMarker");
    ASSERT_TRUE(cJSON_IsString(groupId));
    ASSERT_TRUE(cJSON_IsString(receivedTableName));
    ASSERT_TRUE(cJSON_IsString(triggerTableName));
    EXPECT_STREQ(triggerTableName->valuestring, triggerNames[i] != nullptr ? triggerNames[i] : "");
    ASSERT_TRUE(cJSON_IsNumber(windowStart));
    ASSERT_TRUE(cJSON_IsNumber(windowEnd));
    ASSERT_TRUE(cJSON_IsString(receivedTriggerId));
    ASSERT_TRUE(cJSON_IsString(receivedLineageMarker));
    EXPECT_EQ(std::string(groupId->valuestring), std::to_string(gids[i]));
    EXPECT_EQ(std::string(receivedTableName->valuestring), tableName);
    EXPECT_EQ(static_cast<TSKEY>(windowStart->valuedouble), param.wstart);
    EXPECT_EQ(static_cast<TSKEY>(windowEnd->valuedouble), param.wend);
    EXPECT_STREQ(receivedTriggerId->valuestring, triggerId);
    EXPECT_EQ(std::string(receivedLineageMarker->valuestring), lineageMarker);

    taosArrayDestroy(lineage.pScopes);
  }
}

TEST_F(StreamNotifyTest, NestedDualNotificationFlushesBeforePushAndCountsDeliveryOnce) {
  struct SubmitState {
    int32_t attempts = 0;
    int32_t attemptsBeforePush = 0;
  };
  for (bool pushSucceeds : {true, false}) {
    SCOPED_TRACE(pushSucceeds);
    SubmitState state;
    gTcurlSendState = {};
    Stub stub;
    stub.set(tcurlConnect, pushSucceeds ? MockTcurlConnect : +[](CURL** pConn, const char* url) {
      MockTcurlConnect(pConn, url);
      return TSDB_CODE_FAILED;
    });
    stub.set(tcurlSend, MockTcurlSend);

    SStreamNotifyPersistOpenParam openParam = {};
    tstrncpy(openParam.streamName, "d.s", sizeof(openParam.streamName));
    tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
    tstrncpy(openParam.target.ctbName, "stream_notifications_result", sizeof(openParam.target.ctbName));
    openParam.budgetBytes = 1200;
    openParam.submitParam = &state;
    openParam.submitFp = +[](void* param, const SStreamNotifyUnit*, int8_t* pResult) -> int32_t {
      auto* state = static_cast<SubmitState*>(param);
      if (gTcurlSendState.connectCalls == 0) ++state->attemptsBeforePush;
      *pResult = STREAM_NOTIFY_SUBMIT_OK;
      return ++state->attempts == 1 ? TSDB_CODE_FAILED : TSDB_CODE_SUCCESS;
    };

    const char* url = "ws://unused/nested-dual";
    std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
    ASSERT_NE(urls, nullptr);
    ASSERT_NE(taosArrayPush(urls.get(), &url), nullptr);
    SStreamRunnerTask runner = {};
    runner.task.type = STREAM_RUNNER_TASK;
    runner.notification.calcNotifyOnly = true;
    const int64_t now = taosGetMonoTimestampNs() / 1000;
    ASSERT_EQ(stTaskStatsCreate(STREAM_RUNNER_TASK, STREAM_METRIC_DELIVERED_OUTPUT, now, 1000, &runner.pStats),
              TSDB_CODE_SUCCESS);
    openParam.confirmRowsFp = streamRecordNotifyRunnerOutput;
    openParam.confirmRowsParam = &runner;
    ASSERT_EQ(streamNotifyPersistOpen(&openParam, &runner.task.persistNotify), TSDB_CODE_SUCCESS);

    const std::string content = "{\"payload\":\"" + std::string(800, 'x') + "\"}";
    SSTriggerCalcParam params[3] = {};
    for (auto& param : params) {
      param.notifyType = STRIGGER_EVENT_IDLE;
      param.resultNotifyContent = const_cast<char*>(content.c_str());
      param.notifyResultRows = 3;
    }
    const char* triggerIds[3] = {};
    SStreamNotifyPersistRound* round = nullptr;
    bool accepted = false;
    EXPECT_EQ(streamSendNestedResultNotifyInRound(&runner.task, &round, "1.d.s", "t", "", STREAM_TRIGGER_COUNT, 1,
                                                  urls.get(), 0, params, triggerIds, 3, nullptr, &accepted),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(accepted, pushSucceeds);
    EXPECT_EQ(state.attemptsBeforePush, 2);
    EXPECT_EQ(streamFinishNotifyRound(&runner.task, &round), pushSucceeds ? 0u : 6u);
    EXPECT_EQ(state.attempts, 3);

    SStreamTaskPeriodSnapshot snapshot = {};
    bool rotated = false;
    EXPECT_EQ(stTaskStatsRotatePeriod(runner.pStats, now + STREAM_STATS_PERIOD_US + 1, &snapshot, &rotated),
              TSDB_CODE_SUCCESS);
    EXPECT_TRUE(rotated);
    EXPECT_EQ(snapshot.period.runner.outputRows, pushSucceeds ? 9u : 6u);
    EXPECT_EQ(streamNotifyPersistClose(&runner.task.persistNotify, false), TSDB_CODE_SUCCESS);
    stTaskStatsDestroy(&runner.pStats);
  }
}

TEST_F(StreamNotifyTest, NestedResultPersistsWithoutWebSocketDestination) {
  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  openParam.target.notifyDbUid = 700;
  openParam.target.ctbUid = 0x1234;
  tstrncpy(openParam.target.ctbName, "stream_notifications_1234", sizeof(openParam.target.ctbName));
  openParam.target.schemaVer = 1;
  openParam.target.vgId = 3;
  openParam.streamId = 0x1234;
  openParam.taskId = 0x5678;
  tstrncpy(openParam.streamName, "1.db.stream", sizeof(openParam.streamName));
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;

  SStreamNotifyPersistContext* pContext = nullptr;
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &pContext), TSDB_CODE_SUCCESS);
  ASSERT_NE(pContext, nullptr);

  SStreamTask task = {};
  task.type = STREAM_TRIGGER_TASK;
  task.streamId = openParam.streamId;
  task.taskId = openParam.taskId;
  task.persistNotify = pContext;

  SWindowLineage lineage = {};
  lineage.pScopes = taosArrayInit(1, sizeof(SScopeInstanceId));
  ASSERT_NE(lineage.pScopes, nullptr);
  SScopeInstanceId scope = {};
  scope.layerIndex = 0;
  scope.triggerType = WINDOW_TYPE_INTERVAL;
  scope.openingTs = 1000;
  scope.nativeDiscriminator = 700;
  ASSERT_NE(taosArrayPush(lineage.pScopes, &scope), nullptr);

  char triggerId[STREAM_NESTED_TRIGGER_ID_LEN] = {0};
  ASSERT_EQ(stBuildNestedTriggerId(202, &lineage, 2000, 11, triggerId), TSDB_CODE_SUCCESS);
  taosArrayDestroy(lineage.pScopes);

  SSTriggerCalcParam params[3] = {};
  for (int32_t i = 0; i < 3; ++i) {
    params[i].wstart = 2000 + i * 100;
    params[i].wend = params[i].wstart + 99;
    params[i].notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  }
  params[1].resultNotifyContent = const_cast<char*>("{malformed");
  const char* triggerIds[] = {triggerId, triggerId, triggerId};

  Stub builder;
  builder.set(taosStringBuilderEnsureCapacity, +[](SStringBuilder* sb, size_t size) {
    if (size == 1024) {
      ADD_FAILURE() << "A result without a push destination tried to allocate a WebSocket payload";
      longjmp(sb->jb, 1);
    }
    ASSERT_LE(sb->pos + size, sb->size);
  });

  bool attempted = false;
  bool accepted = false;
  ASSERT_EQ(streamSendNestedResultNotifyContent(&task, "1.db.stream", "result_table", "", STREAM_TRIGGER_COUNT, 202,
                                                nullptr, 0, params, triggerIds, 3, &attempted, &accepted),
            TSDB_CODE_SUCCESS);
  EXPECT_TRUE(attempted);
  EXPECT_FALSE(accepted);
  ASSERT_EQ(sink.rows.size(), 1u);
  EXPECT_NE(sink.rows[0].find("\"windowStart\":2000"), std::string::npos);
  EXPECT_EQ(sink.rows[0].find("\"windowStart\":2100"), std::string::npos);
  EXPECT_NE(sink.rows[0].find("\"windowStart\":2200"), std::string::npos);
  EXPECT_NE(sink.rows[0].find("\"groupId\":\"202\""), std::string::npos);

  ASSERT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  task.persistNotify = nullptr;
}

TEST_F(StreamNotifyTest, PersistStatsCountEventSerializationFailures) {
  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  openParam.target.notifyDbUid = 700;
  openParam.target.ctbUid = 0x1234;
  tstrncpy(openParam.target.ctbName, "stream_notifications_1234", sizeof(openParam.target.ctbName));
  openParam.target.schemaVer = 1;
  openParam.target.vgId = 3;
  openParam.streamId = 0x1234;
  openParam.taskId = 0x5678;
  tstrncpy(openParam.streamName, "1.db.stream", sizeof(openParam.streamName));
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;

  SStreamNotifyPersistContext *pContext = nullptr;
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &pContext), TSDB_CODE_SUCCESS);

  SStreamTask task = {};
  task.persistNotify = pContext;
  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  SStreamNotifyPersistStats stats = {};

  Stub failBuild;
  failBuild.set(streamBuildNotifyEventJson,
                +[](int32_t, int64_t, const SSTriggerCalcParam *, const char *, const char *, int8_t, int32_t, char **ppJson,
                    int32_t *pBytes) -> int32_t {
                  *ppJson = nullptr;
                  *pBytes = 0;
                  return TSDB_CODE_STREAM_INVALID_NOTIFY;
                });
  EXPECT_EQ(TSDB_CODE_STREAM_INVALID_NOTIFY,
            streamNotifyPersistCollectRound(&task, "result_table", "", STREAM_TRIGGER_COUNT, 202,
                                            TSDB_TIME_PRECISION_MILLI, &param, 1, &stats));
  EXPECT_EQ(0, stats.numOfEvents);
  EXPECT_EQ(1, stats.numOfRejected);

  ASSERT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

TEST_F(StreamNotifyTest, PersistCombinesGroupsUntilRoundEnds) {
  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;
  tstrncpy(openParam.streamName, "1.db.stream", sizeof(openParam.streamName));
  openParam.target.ctbUid = 0x1234;
  openParam.target.schemaVer = 1;
  openParam.target.vgId = 3;
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  tstrncpy(openParam.target.ctbName, "stream_notifications_1234", sizeof(openParam.target.ctbName));

  SStreamTask task = {};
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &task.persistNotify), TSDB_CODE_SUCCESS);
  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  SStreamNotifyPersistRound* pRound = nullptr;
  for (int64_t groupId : {101, 202}) {
    ASSERT_EQ(streamSendNotifyContentInRound(&task, &pRound, openParam.streamName, "result_table", "",
                                             STREAM_TRIGGER_COUNT, groupId, TSDB_TIME_PRECISION_MILLI, nullptr, 0,
                                             &param, 1, nullptr, nullptr),
              TSDB_CODE_SUCCESS);
  }
  EXPECT_TRUE(sink.rows.empty());
  streamFinishNotifyRound(&task, &pRound);
  ASSERT_EQ(sink.rows.size(), 1u);
  EXPECT_NE(sink.rows[0].find("\"groupId\":\"101\""), std::string::npos);
  EXPECT_NE(sink.rows[0].find("\"groupId\":\"202\""), std::string::npos);
  ASSERT_EQ(streamNotifyPersistClose(&task.persistNotify, false), TSDB_CODE_SUCCESS);
}

TEST_F(StreamNotifyTest, DualNotificationCountsPersistedRowsWhenPushCannotEnqueue) {
  ASSERT_FALSE(gStreamMgmt.notifyWorkerPool.inited);
  NestedPersistSink sink;
  SStreamNotifyPersistOpenParam openParam = {};
  tstrncpy(openParam.streamName, "d.s", sizeof(openParam.streamName));
  tstrncpy(openParam.target.notifyDbFName, "1.notify", sizeof(openParam.target.notifyDbFName));
  tstrncpy(openParam.target.ctbName, "stream_notifications_result", sizeof(openParam.target.ctbName));
  openParam.submitFp = NestedPersistSink::send;
  openParam.submitParam = &sink;
  std::unique_ptr<SArray, ArrayDeleter> urls(taosArrayInit(1, sizeof(char*)));
  ASSERT_NE(urls, nullptr);
  const char* url = "ws://localhost";
  ASSERT_NE(taosArrayPush(urls.get(), &url), nullptr);

  SStreamRunnerTask runner = {};
  runner.task.type = STREAM_RUNNER_TASK;
  runner.notification.calcNotifyOnly = true;
  ASSERT_EQ(streamNotifyPersistOpen(&openParam, &runner.task.persistNotify), TSDB_CODE_SUCCESS);
  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  param.notifyResultRows = 3;
  SStreamNotifyPersistRound* round = nullptr;
  bool accepted = false;
  EXPECT_EQ(streamSendNotifyContentInRound(&runner.task, &round, "1.d.s", "", "", STREAM_TRIGGER_COUNT, 1,
                                            TSDB_TIME_PRECISION_MILLI, urls.get(), 0, &param, 1, nullptr, &accepted),
            TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
  EXPECT_FALSE(accepted);
  EXPECT_EQ(streamFinishNotifyRound(&runner.task, &round), 3u);
  EXPECT_EQ(sink.rows.size(), 1u);
  EXPECT_EQ(streamNotifyPersistClose(&runner.task.persistNotify, false), TSDB_CODE_SUCCESS);
}

TEST_F(StreamNotifyTest, PersistEncoderChecksCombinedEventSize) {
  SSTriggerCalcParam param = {};
  param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
  char* pJson = nullptr;
  int32_t bytes = 0;
  ASSERT_EQ(streamBuildNotifyEventJson(STREAM_TRIGGER_COUNT, 42, &param, "result_table", "",
                                      TSDB_TIME_PRECISION_MILLI, STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES, &pJson, &bytes),
            TSDB_CODE_SUCCESS);
  taosMemoryFree(pJson);
  std::string result = "{\"result\":\"" + std::string(100000, 'x') + "\"}";
  param.resultNotifyContent = const_cast<char*>(result.c_str());
  EXPECT_EQ(streamBuildNotifyEventJson(STREAM_TRIGGER_COUNT, 42, &param, "result_table", "",
                                      TSDB_TIME_PRECISION_MILLI, bytes + 5, &pJson, &bytes),
            TSDB_CODE_STREAM_INVALID_NOTIFY);
  EXPECT_EQ(pJson, nullptr);
  EXPECT_EQ(bytes, 0);
}

}  // namespace

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
