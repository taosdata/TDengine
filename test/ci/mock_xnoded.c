/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

// Feature test macros must precede all system headers to expose nanosleep.
#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include <errno.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
typedef SOCKET mock_socket_t;
#define MOCK_INVALID_SOCKET INVALID_SOCKET
#else
#include <poll.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
typedef int mock_socket_t;
#define MOCK_INVALID_SOCKET (-1)
#endif

// The real xnoded binds its socket well after taosd's 100ms spawn check, so
// the first CREATE XNODE must wait for readiness. Binding late keeps that path covered.
#define MOCK_DEFAULT_BIND_DELAY_MS 500

static volatile sig_atomic_t stop_requested = 0;
static int last_lost_id = -1;
static int last_lost_active = 0;
static int lost_delete_count = 0;
static int force_delete_count = 0;
static int cancel_fail_pending = 0;
static int draining_id = -1;
static int undrain_attempt = 0;

enum CreateResult { CREATE_OK, OWNER_CONFLICT, CREDENTIAL_MISMATCH, UNKNOWN_CONFLICT };

static void request_stop(int signal_number) {
  (void)signal_number;
  stop_requested = 1;
}

static int mock_strncasecmp(const char *left, const char *right, size_t count) {
#ifdef _WIN32
  return _strnicmp(left, right, count);
#else
  return strncasecmp(left, right, count);
#endif
}

static void mock_sleep_ms(long milliseconds) {
  if (milliseconds <= 0) return;
#ifdef _WIN32
  Sleep((DWORD)milliseconds);
#else
  struct timespec delay = {.tv_sec = milliseconds / 1000,
                           .tv_nsec = (milliseconds % 1000) * 1000000L};
  while (nanosleep(&delay, &delay) != 0 && errno == EINTR && !stop_requested) {
  }
#endif
}

static void mock_close_socket(mock_socket_t socket_fd) {
#ifdef _WIN32
  closesocket(socket_fd);
#else
  close(socket_fd);
#endif
}

static int read_request(mock_socket_t client, char *method, char *path, enum CreateResult *create_result,
                        int *response_lost, int *xnode_id) {
  char request[16384];
  size_t received = 0;
  char *headers_end = NULL;

  while (received < sizeof(request) - 1) {
    int count = (int)recv(client, request + received, (int)(sizeof(request) - 1 - received), 0);
    if (count <= 0) return -1;
    received += (size_t)count;
    request[received] = '\0';
    headers_end = strstr(request, "\r\n\r\n");
    if (headers_end != NULL) break;
  }
  if (headers_end == NULL || sscanf(request, "%15s %255s", method, path) != 2) return -1;

  size_t content_length = 0;
  char *header = strstr(request, "\r\n");
  while (header != NULL && header < headers_end) {
    header += 2;
    if (mock_strncasecmp(header, "Content-Length:", 15) == 0) {
      content_length = strtoul(header + 15, NULL, 10);
      break;
    }
    header = strstr(header, "\r\n");
  }

  size_t body_offset = (size_t)(headers_end + 4 - request);
  size_t body_received = received - body_offset;
  while (body_received < content_length) {
    char overflow[4096];
    int count = received < sizeof(request) - 1
                    ? (int)recv(client, request + received, (int)(sizeof(request) - 1 - received), 0)
                    : (int)recv(client, overflow, (int)sizeof(overflow), 0);
    if (count <= 0) return -1;
    if (received < sizeof(request) - 1) {
      received += (size_t)count;
      request[received] = '\0';
    }
    body_received += (size_t)count;
  }
  if (strcmp(method, "POST") != 0 || strcmp(path, "/xnode") != 0) return 0;
  const char *body = headers_end + 4;
  const char *token = getenv("XNODED_TOKEN");
  if (strstr(body, "mock-owner-conflict") != NULL) {
    *create_result = OWNER_CONFLICT;
  } else if (strstr(body, "mock-rotated-credential") != NULL && (token == NULL || *token == '\0')) {
    *create_result = CREDENTIAL_MISMATCH;
  } else if (strstr(body, "mock-unknown-conflict") != NULL) {
    *create_result = UNKNOWN_CONFLICT;
  }
  *response_lost = strstr(body, "mock-response-lost") != NULL || strstr(body, "mock-cancel-unavailable") != NULL;
  if (*response_lost) {
    cancel_fail_pending = strstr(body, "mock-cancel-unavailable") != NULL;
    const char *id_field = strstr(body, "\"id\"");
    if (id_field != NULL && (id_field = strchr(id_field, ':')) != NULL) {
      *xnode_id = (int)strtol(id_field + 1, NULL, 10);
    }
  }
  return 0;
}

static void serve_client(mock_socket_t client, int syntax_mode, int busy_mode) {
  char method[16];
  char path[256];
  enum CreateResult create_result = CREATE_OK;
  int response_lost = 0;
  int xnode_id = -1;
  if (read_request(client, method, path, &create_result, &response_lost, &xnode_id) != 0) return;

  if (response_lost) {
    last_lost_id = xnode_id;
    last_lost_active = 1;
    return;
  }
  if (strcmp(method, "DELETE") == 0 && strstr(path, "?force=true") != NULL) {
    force_delete_count++;
  }
  if (strcmp(method, "DELETE") == 0 && strstr(path, "?force=true") != NULL &&
      sscanf(path, "/xnode/%d", &xnode_id) == 1 && xnode_id == last_lost_id) {
    if (cancel_fail_pending) {
      cancel_fail_pending = 0;
      return;
    }
    last_lost_active = 0;
    lost_delete_count++;
  }

  if (syntax_mode && ((strcmp(method, "POST") == 0 &&
                       (strncmp(path, "/xnode/drain/", 13) == 0 ||
                        strncmp(path, "/xnode/undrain/", 15) == 0 || strcmp(path, "/task/check") == 0)) ||
                      (strcmp(method, "DELETE") == 0 && strncmp(path, "/xnode/", 7) == 0 &&
                       strstr(path, "force=true") == NULL))) {
    return;
  }

  const char *body = "{}";
  const char *content_type = "application/json; charset=utf-8";
  const char *status = create_result == CREATE_OK ? "200 OK" : "409 Conflict";
  if (create_result == OWNER_CONFLICT) {
    body = "{\"error_id\":\"XNODE_OWNED_BY_OTHER_CLUSTER\",\"params\":{}}";
  } else if (create_result == CREDENTIAL_MISMATCH) {
    body = "{\"error_id\":\"XNODED_ERROR\",\"params\":{},\"message\":\"Previous credential still in use\"}";
  } else if (create_result == UNKNOWN_CONFLICT) {
    body = "{\"error_id\":\"UNKNOWN_CONFLICT\",\"params\":{},\"message\":\"Xnode is already owned by another cluster\"}";
  }

  char error_body[4097 + 1];
  if (busy_mode && strcmp(method, "POST") == 0) {
    int node = -1;
    int drain = sscanf(path, "/xnode/drain/%d", &node) == 1;
    int undrain = sscanf(path, "/xnode/undrain/%d", &node) == 1;
    if (drain && draining_id != node) {
      draining_id = node;
      undrain_attempt = 0;
    } else if ((drain || undrain) && node == draining_id) {
      int attempt = undrain ? ++undrain_attempt : 0;
      status = "409 Conflict";
      body = error_body;
      snprintf(error_body, sizeof(error_body), "{\"error_id\":\"XNODE_BUSY\",\"params\":{\"xnode_id\":%d}}", node);
      switch (attempt) {
        case 0:
        case 1:
          break;
        case 2:
          snprintf(error_body, sizeof(error_body),
                   "{\"error_id\":\"XNODE_HAS_JOBS\",\"params\":{\"xnode_id\":%d,\"jobs\":3},\"message\":\"Move jobs\"}", node);
          break;
        case 3:
          content_type = "text/plain";
          break;
        case 4:
          snprintf(error_body, sizeof(error_body), "Xnode %d is busy; retry later", node);
          break;
        case 5:
          status = "200 OK";
          break;
        case 6:
          status = "504 Gateway Timeout";
          break;
        case 7: {
          size_t length = strlen(error_body);
          memset(error_body + length, ' ', sizeof(error_body) - length - 1);
          error_body[sizeof(error_body) - 1] = '\0';
          break;
        }
        default:
          status = "200 OK";
          body = "{}";
          draining_id = -1;
          break;
      }
    }
  }
  if (strcmp(method, "POST") == 0 && strncmp(path, "/task/drop/", 11) == 0) {
    body = "{\"cleanup_required\":true}";
  }
  char state_body[128];
  if (strcmp(method, "GET") == 0 && strcmp(path, "/mock/state") == 0) {
    snprintf(state_body, sizeof(state_body),
             "{\"active\":%s,\"delete_count\":%d,\"force_delete_count\":%d}",
             last_lost_active ? "true" : "false", lost_delete_count, force_delete_count);
    body = state_body;
  }
  if (strcmp(method, "GET") == 0 && strncmp(path, "/xnode/", 7) == 0) {
    body = syntax_mode ? "{\"status\":\"offline\"}" : "{\"status\":\"online\"}";
  }
  char response[sizeof(error_body) + 256];
  int response_length = snprintf(response, sizeof(response),
                                 "HTTP/1.1 %s\r\nContent-Type: %s\r\n"
                                 "Content-Length: %zu\r\nConnection: close\r\n\r\n%s",
                                 status, content_type, strlen(body), body);
  if (response_length > 0 && (size_t)response_length < sizeof(response)) {
    size_t sent = 0;
    while (sent < (size_t)response_length) {
      int count = (int)send(client, response + sent, (int)((size_t)response_length - sent), 0);
      if (count <= 0) break;
      sent += (size_t)count;
    }
  }
}

static long read_optional_listen_delay(const char *socket_path) {
  char delay_path[4096] = {0};
  const char *override = getenv("XNODED_TEST_MOCK_DELAY_FILE");
  if (override != NULL && override[0] != '\0') {
    if (strlen(override) >= sizeof(delay_path)) {
      fprintf(stderr, "mock xnoded delay file path is too long: %s\n", override);
      return 0;
    }
    strcpy(delay_path, override);
  } else {
#ifdef _WIN32
    (void)socket_path;
    return 0;
#else
    if (snprintf(delay_path, sizeof(delay_path), "%s.listen-delay", socket_path) <= 0) return 0;
#endif
  }
  FILE *delay_file = fopen(delay_path, "r");
  if (delay_file == NULL) return 0;
  long listen_delay_ms = 0;
  int matched = fscanf(delay_file, "%ld", &listen_delay_ms);
  fclose(delay_file);
  return matched == 1 && listen_delay_ms > 0 ? listen_delay_ms : 0;
}

static mock_socket_t open_listener(const char *listen_target) {
#ifdef _WIN32
  WSADATA wsa_data;
  if (WSAStartup(MAKEWORD(2, 2), &wsa_data) != 0) {
    fprintf(stderr, "mock xnoded cannot initialize Winsock\n");
    return MOCK_INVALID_SOCKET;
  }
  const char *colon = strrchr(listen_target, ':');
  if (colon == NULL || colon == listen_target || colon[1] == '\0') {
    fprintf(stderr, "mock xnoded requires host:port listen address: %s\n", listen_target);
    WSACleanup();
    return MOCK_INVALID_SOCKET;
  }
  char host[256] = {0};
  size_t host_length = (size_t)(colon - listen_target);
  if (host_length >= sizeof(host)) {
    fprintf(stderr, "mock xnoded listen host is too long: %s\n", listen_target);
    WSACleanup();
    return MOCK_INVALID_SOCKET;
  }
  memcpy(host, listen_target, host_length);

  struct addrinfo hints;
  memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_protocol = IPPROTO_TCP;
  struct addrinfo *addresses = NULL;
  int address_code = getaddrinfo(host, colon + 1, &hints, &addresses);
  if (address_code != 0 || addresses == NULL) {
    fprintf(stderr, "mock xnoded cannot resolve %s: %d\n", listen_target, address_code);
    WSACleanup();
    return MOCK_INVALID_SOCKET;
  }
  mock_socket_t listener = socket(addresses->ai_family, addresses->ai_socktype, addresses->ai_protocol);
  if (listener == INVALID_SOCKET) {
    fprintf(stderr, "mock xnoded cannot create listener: %d\n", WSAGetLastError());
    freeaddrinfo(addresses);
    WSACleanup();
    return MOCK_INVALID_SOCKET;
  }
#ifdef SO_EXCLUSIVEADDRUSE
  BOOL exclusive = TRUE;
  (void)setsockopt(listener, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, (const char *)&exclusive, sizeof(exclusive));
#endif
  if (bind(listener, addresses->ai_addr, (int)addresses->ai_addrlen) != 0) {
    fprintf(stderr, "mock xnoded cannot bind %s: %d\n", listen_target, WSAGetLastError());
    freeaddrinfo(addresses);
    mock_close_socket(listener);
    WSACleanup();
    return MOCK_INVALID_SOCKET;
  }
  freeaddrinfo(addresses);
  return listener;
#else
  struct sockaddr_un address = {.sun_family = AF_UNIX};
  if (strlen(listen_target) >= sizeof(address.sun_path)) {
    fprintf(stderr, "mock xnoded socket path is too long: %s\n", listen_target);
    return MOCK_INVALID_SOCKET;
  }
  strcpy(address.sun_path, listen_target);
  mock_socket_t listener = socket(AF_UNIX, SOCK_STREAM, 0);
  if (listener < 0 || bind(listener, (struct sockaddr *)&address, sizeof(address)) != 0) {
    fprintf(stderr, "mock xnoded cannot bind %s: %s\n", listen_target, strerror(errno));
    if (listener >= 0) mock_close_socket(listener);
    return MOCK_INVALID_SOCKET;
  }
  return listener;
#endif
}

int main(void) {
  const char *socket_path = getenv("XNODED_LISTEN");
  const char *mode = getenv("XNODED_TEST_MOCK_MODE");
  if (socket_path == NULL || mode == NULL ||
      (strcmp(mode, "syntax") != 0 && strcmp(mode, "priv") != 0 && strcmp(mode, "busy") != 0)) {
    fprintf(stderr, "mock xnoded requires XNODED_LISTEN and XNODED_TEST_MOCK_MODE\n");
    return 1;
  }

#ifndef _WIN32
  signal(SIGPIPE, SIG_IGN);
#endif
  signal(SIGTERM, request_stop);
  signal(SIGINT, request_stop);

  const char *delay_env = getenv("XNODED_TEST_MOCK_BIND_DELAY_MS");
  long delay_ms = delay_env != NULL ? strtol(delay_env, NULL, 10) : MOCK_DEFAULT_BIND_DELAY_MS;
  mock_sleep_ms(delay_ms);
  if (stop_requested) return 0;

  mock_socket_t listener = open_listener(socket_path);
  if (listener == MOCK_INVALID_SOCKET) return 1;

#ifdef _WIN32
  // taosd probes TCP xnoded readiness with connect-only. Match the real daemon
  // by listening immediately; the configured delay still applies before HTTP
  // requests are accepted and answered.
  if (listen(listener, 16) != 0) {
    fprintf(stderr, "mock xnoded cannot listen on %s: %d\n", socket_path, WSAGetLastError());
    mock_close_socket(listener);
    WSACleanup();
    return 1;
  }
#endif

  long listen_delay_ms = read_optional_listen_delay(socket_path);
  mock_sleep_ms(listen_delay_ms);
  if (stop_requested) {
    mock_close_socket(listener);
#ifdef _WIN32
    WSACleanup();
#endif
    return 0;
  }
#ifndef _WIN32
  if (listen(listener, 16) != 0) {
    mock_close_socket(listener);
    return 1;
  }
#endif
  fprintf(stderr, "mock xnoded listening on %s (mode=%s)\n", socket_path, mode);

  while (!stop_requested) {
#ifdef _WIN32
    fd_set read_set;
    FD_ZERO(&read_set);
    FD_SET(listener, &read_set);
    struct timeval timeout = {.tv_sec = 1, .tv_usec = 0};
    int ready = select(0, &read_set, NULL, NULL, &timeout);
    if (ready < 0) break;
    if (ready > 0 && FD_ISSET(listener, &read_set)) {
      mock_socket_t client = accept(listener, NULL, NULL);
      if (client != INVALID_SOCKET) {
        serve_client(client, strcmp(mode, "syntax") == 0, strcmp(mode, "busy") == 0);
        mock_close_socket(client);
      }
    }
#else
    struct pollfd descriptor = {.fd = listener, .events = POLLIN};
    int ready = poll(&descriptor, 1, 1000);
    if (ready < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (descriptor.revents & POLLIN) {
      int client = accept(listener, NULL, NULL);
      if (client >= 0) {
        serve_client(client, strcmp(mode, "syntax") == 0, strcmp(mode, "busy") == 0);
        mock_close_socket(client);
      }
    }
#endif
  }

  mock_close_socket(listener);
#ifdef _WIN32
  WSACleanup();
#endif
  return 0;
}
