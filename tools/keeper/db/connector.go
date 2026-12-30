// Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/sirupsen/logrus"
	taosErrors "github.com/taosdata/driver-go/v3/errors"
	_ "github.com/taosdata/driver-go/v3/taosRestful"
	"github.com/taosdata/taoskeeper/infrastructure/config"
	"github.com/taosdata/taoskeeper/infrastructure/log"
	"github.com/taosdata/taoskeeper/util"
)

type Connector struct {
	db    *sql.DB
	token string
}

type Data struct {
	Head []string        `json:"head"`
	Data [][]interface{} `json:"data"`
}

var dbLogger = log.GetLogger("DB ")

// buildRESTfulDSN builds the taosRestful DSN, which is the only record of what
// this connection trusts. Username and password are query-escaped because the
// driver runs them through url.QueryUnescape when it parses the DSN.
//
// dbname and token are passed verbatim. The driver does not unescape either:
// it takes the database name as the text after the last '/' in the DSN and
// builds a url.URL out of it, so the URL escapes the name exactly once. An
// escape applied here would be escaped a second time and reach the server as a
// different name ("metrics db" would arrive as "metrics%2520db"), so these are
// guarded by validateDBName and ValidateBearerToken instead.
//
// skipVerify comes from configuration — the only place an operator can turn
// certificate verification off.
func buildRESTfulDSN(username, password, protocol, host string, port int, dbname string, token string) string {
	auth := ""
	if token == "" {
		auth = url.QueryEscape(username) + ":" + url.QueryEscape(password)
	}

	dsn := fmt.Sprintf("%s@%s(%s:%d)/%s?skipVerify=%t",
		auth, protocol, host, port, dbname, config.Conf.TDengine.SkipVerify)
	if token != "" {
		dsn += "&bearerToken=" + token
	}
	return dsn
}

// SetRequestAuth applies the selected TDengine credential to a schemaless request.
func SetRequestAuth(req *http.Request, username, password, token string) {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		return
	}
	req.SetBasicAuth(username, password)
}

func NewConnector(username, password, host string, port int, usessl bool) (*Connector, error) {
	return NewConnectorWithDbAndToken(username, password, "", host, port, "", usessl)
}

func NewConnectorWithDb(username, password, host string, port int, dbname string, usessl bool) (*Connector, error) {
	return NewConnectorWithDbAndToken(username, password, "", host, port, dbname, usessl)
}

// validateDBName rejects a database name that would change how the DSN parses.
// The driver scans for the last '/' in the whole DSN and then takes everything
// up to the first '?' as the database name, so a '?' in the name ends the name
// early and turns the remainder into DSN parameters — dropping skipVerify and
// the token along with it. Nothing else is restricted: the driver escapes the
// path itself, so spaces and non-ASCII names arrive intact.
func validateDBName(dbname string) error {
	if strings.ContainsRune(dbname, '?') {
		return fmt.Errorf("invalid database name %q: must not contain '?'", dbname)
	}
	return nil
}

// ValidateBearerToken rejects a token that would change the DSN query string or
// the Authorization header it is written into. The driver splits the query on
// '&', so an unescaped one could append driver parameters (skipVerify among
// them); it also scans for the last '/' in the whole DSN, so a '/' in the token
// would move that boundary and silently drop every parameter. Whitespace is
// rejected because the token is written into a header. '=' is allowed: the
// driver splits a parameter on the first '=' only, so a padded token keeps its
// full value.
func ValidateBearerToken(token string) error {
	if token == "" {
		return nil
	}
	if strings.ContainsAny(token, "&/") || strings.ContainsFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return fmt.Errorf("invalid token: must not contain '&', '/' or whitespace or control characters")
	}
	return nil
}

func NewConnectorWithDbAndToken(username, password, token, host string, port int, dbname string, usessl bool) (*Connector, error) {
	return newConnectorWithDbAndToken(username, password, token, host, port, dbname, usessl, 0)
}

// NewMonitoringConnector opens a REST connection pool for monitoring SQL.
func NewMonitoringConnector(username, password, host string, port int, dbname string, usessl bool) (*Connector, error) {
	return NewMonitoringConnectorWithToken(username, password, "", host, port, dbname, usessl)
}

// NewMonitoringConnectorWithToken opens a monitoring pool with the selected credential.
func NewMonitoringConnectorWithToken(username, password, token, host string, port int, dbname string, usessl bool) (*Connector, error) {
	return newConnectorWithDbAndToken(username, password, token, host, port, dbname, usessl, 300*time.Second)
}

func newConnectorWithDbAndToken(username, password, token, host string, port int, dbname string, usessl bool, idleConnTimeout time.Duration) (*Connector, error) {
	if err := ValidateBearerToken(token); err != nil {
		return nil, err
	}
	if err := validateDBName(dbname); err != nil {
		return nil, err
	}

	var protocol string
	if usessl {
		protocol = "https"
	} else {
		protocol = "http"
	}

	dbLogger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: util.GetQidOwn(config.Conf.InstanceID)})
	dbLogger.Tracef("connect to adapter, host:%s, port:%d, usessl:%v", host, port, usessl)

	dsn := buildRESTfulDSN(username, password, protocol, host, port, dbname, token)
	if idleConnTimeout > 0 {
		dsn += "&idleConnTimeout=" + idleConnTimeout.String()
	}
	db, err := sql.Open("taosRestful", dsn)
	if err != nil {
		err = RedactBearerToken(err, token)
		dbLogger.Errorf("connect to adapter failed, host:%s, port:%d, db:%s, usessl:%v, error:%s", host, port, dbname, usessl, err)
		return nil, err
	}

	dbLogger.Tracef("connect to adapter success, host:%s, port:%d, db:%s, usessl:%v", host, port, dbname, usessl)
	return &Connector{db: db, token: token}, nil
}

// RedactBearerToken removes the token if an upstream error echoes it.
func RedactBearerToken(err error, token string) error {
	if err == nil || token == "" || !strings.Contains(err.Error(), token) {
		return err
	}
	message := strings.ReplaceAll(err.Error(), token, "[REDACTED]")
	var taosErr *taosErrors.TaosError
	if errors.As(err, &taosErr) {
		return &taosErrors.TaosError{Code: taosErr.Code, ErrStr: strings.ReplaceAll(taosErr.ErrStr, token, "[REDACTED]")}
	}
	return errors.New(message)
}

type ReqIDKeyTy string

const ReqIDKey ReqIDKeyTy = "taos_req_id"

// TSDB_CODE_MND_AUTH_FAILURE, the only TDengine error whose message is "Authentication failure"
const authFailureErrCode int32 = 0x0357

// Low 16 bits of the corresponding TDengine codes in include/util/taoserror.h.
const (
	invalidTokenErrCode  int32 = 0x023E // TSDB_CODE_TSC_INVALID_TOKEN
	tokenNotExistErrCode int32 = 0x0349 // TSDB_CODE_MND_TOKEN_NOT_EXIST
	tokenExpiredErrCode  int32 = 0x034D // TSDB_CODE_MND_TOKEN_EXPIRED
	tokenDisabledErrCode int32 = 0x034E // TSDB_CODE_MND_TOKEN_DISABLED
)

// isAuthFailure reports whether err is a TDengine authentication failure,
// identified by its typed error code. The error text is deliberately not
// matched: TDengine echoes the submitted SQL back in its syntax errors, so
// matching text let any network peer terminate keeper with a crafted request.
//
// An untyped HTTP 401 is not an authentication failure either. The driver
// returns "server response: 401 Unauthorized - ..." when something other than
// taosAdapter answers with a non-TDengine body (an ingress, a WAF, a connection
// pointed at the wrong port); exiting on that would turn any such intermediary
// into a restart loop. It is reported as an ordinary error instead.
func isAuthFailure(err error) bool {
	var taosErr *taosErrors.TaosError
	return errors.As(err, &taosErr) && taosErr.Code == authFailureErrCode
}

// IsTokenAuthFailure reports TDengine authentication errors in Bearer token mode.
// The driver exposes the low 16 bits of TDengine's error codes.
func IsTokenAuthFailure(err error) bool {
	var taosErr *taosErrors.TaosError
	if !errors.As(err, &taosErr) {
		return false
	}
	// TSDB_CODE_MND_TOKEN_NOT_AVAILABLE (0x0348) is retryable because token
	// metadata may be temporarily unavailable.
	switch taosErr.Code {
	case invalidTokenErrCode, tokenNotExistErrCode, tokenExpiredErrCode, tokenDisabledErrCode, authFailureErrCode:
		return true
	default:
		return false
	}
}

type RetryConfig struct {
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Logger      *logrus.Entry
	stopOnError func(error) bool
}

var defaultRetryConfig = RetryConfig{
	BaseDelay: 5 * time.Second,
	MaxDelay:  60 * time.Second,
}

type operationWithResult[T any] func() (T, error)

func (c *Connector) Exec(ctx context.Context, sql string, qid uint64) (int64, error) {
	dbLogger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: qid})
	ctx = context.WithValue(ctx, ReqIDKey, int64(qid))

	dbLogger.Tracef("call adapter to execute sql:%s", sql)
	startTime := time.Now()
	res, err := c.db.ExecContext(ctx, sql)

	endTime := time.Now()
	latency := endTime.Sub(startTime)

	if err != nil {
		if c.token == "" && isAuthFailure(err) {
			dbLogger.Error("Authentication failure")
			ctxLog, cancelLog := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelLog()
			log.Close(ctxLog)
			os.Exit(1)
		}
		err = RedactBearerToken(err, c.token)
		dbLogger.Errorf("latency:%v, sql:%s, err:%s", latency, sql, err)
		return 0, err
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		dbLogger.Errorf("latency:%v, err:%s", latency, err)
		return rowsAffected, err
	}

	dbLogger.Tracef("response ok, rowsAffected:%v, latency:%v", rowsAffected, latency)

	return rowsAffected, err
}

func logData(data *Data, logger *logrus.Entry) {
	if data == nil {
		logger.Tracef("No data to display")
		return
	}

	jsonData, err := json.Marshal(data)
	if err != nil {
		logger.Errorf("Failed to marshal data to JSON: %v", err)
		return
	}
	logger.Tracef("query result data:%s", jsonData)
}

func (c *Connector) Query(ctx context.Context, sql string, qid uint64) (*Data, error) {
	dbLogger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: qid})
	ctx = context.WithValue(ctx, ReqIDKey, int64(qid))

	dbLogger.Tracef("call adapter to execute query, sql:%s", sql)

	startTime := time.Now()
	rows, err := c.db.QueryContext(ctx, sql)

	endTime := time.Now()
	latency := endTime.Sub(startTime)

	if err != nil {
		if c.token == "" && isAuthFailure(err) {
			dbLogger.Error("Authentication failure")
			ctxLog, cancelLog := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelLog()
			log.Close(ctxLog)
			os.Exit(1)
		}
		err = RedactBearerToken(err, c.token)
		dbLogger.Errorf("latency:%v, sql:%s, err:%s", latency, sql, err)
		return nil, err
	}

	dbLogger.Tracef("response ok, latency:%v, sql:%s", latency, sql)

	data := &Data{}
	data.Head, err = rows.Columns()
	columnCount := len(data.Head)
	if err != nil {
		dbLogger.Errorf("get columns error, msg:%s", err)
		return nil, err
	}
	scanData := make([]interface{}, columnCount)
	for rows.Next() {
		tmp := make([]interface{}, columnCount)
		for i := 0; i < columnCount; i++ {
			scanData[i] = &tmp[i]
		}
		err = rows.Scan(scanData...)
		if err != nil {
			rows.Close()
			dbLogger.Errorf("rows scan error, msg:%s", err)
			return nil, err
		}
		data.Data = append(data.Data, tmp)
	}

	if dbLogger.Logger.IsLevelEnabled(logrus.TraceLevel) {
		logData(data, dbLogger)
	}
	return data, nil
}

func (c *Connector) Close() error {
	return c.db.Close()
}

func (c *Connector) SetPoolSize(size int) {
	c.db.SetMaxOpenConns(size)
	c.db.SetMaxIdleConns(size)
}

func executeWithRetry[T any](config RetryConfig, op operationWithResult[T]) (T, error) {
	return executeWithRetryContext(context.Background(), config, op)
}

func executeWithRetryContext[T any](ctx context.Context, config RetryConfig, op operationWithResult[T]) (T, error) {
	var (
		zero    T
		delay   = config.BaseDelay
		attempt = 0
	)

	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		result, err := op()
		if err == nil {
			return result, nil
		}

		if config.stopOnError != nil && config.stopOnError(err) {
			return zero, err
		}

		attempt++
		config.Logger.Errorf("Attempt %d failed, error: %v, retrying in %v...",
			attempt, err, delay)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
		delay = time.Duration(math.Min(float64(delay)*2, float64(config.MaxDelay)))
	}
}

func (c *Connector) retryConfig(qid uint64) RetryConfig {
	retry := defaultRetryConfig
	retry.Logger = dbLogger.WithFields(logrus.Fields{config.ReqIDKey: qid})
	if c.token != "" {
		retry.stopOnError = IsTokenAuthFailure
	}
	return retry
}

// RetryWithContext retries a sequence until it succeeds, the context ends,
// or it encounters a definitive Bearer authentication or other permanent error.
func (c *Connector) RetryWithContext(ctx context.Context, qid uint64, permanentErr error, run func() error) error {
	retry := c.retryConfig(qid)
	stopOnError := retry.stopOnError
	retry.stopOnError = func(err error) bool {
		return errors.Is(err, permanentErr) || (stopOnError != nil && stopOnError(err))
	}
	_, err := executeWithRetryContext(ctx, retry, func() (struct{}, error) {
		return struct{}{}, run()
	})
	return err
}

func (c *Connector) ExecWithRetryForever(ctx context.Context, sql string, qid uint64) (int64, error) {
	return executeWithRetryContext(ctx, c.retryConfig(qid), func() (int64, error) {
		return c.Exec(ctx, sql, qid)
	})
}

func (c *Connector) QueryWithRetryForever(ctx context.Context, sql string, qid uint64) (*Data, error) {
	return executeWithRetryContext(ctx, c.retryConfig(qid), func() (*Data, error) {
		return c.Query(ctx, sql, qid)
	})
}

func NewConnectorWithRetryForever(username, password, host string, port int, usessl bool) (*Connector, error) {
	logger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: util.GetQidOwn(config.Conf.InstanceID)})
	config := defaultRetryConfig
	config.Logger = logger

	return executeWithRetry(config, func() (*Connector, error) {
		return NewConnector(username, password, host, port, usessl)
	})
}

func NewConnectorWithDbWithRetryForever(username, password, host string, port int, dbname string, usessl bool) (*Connector, error) {
	logger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: util.GetQidOwn(config.Conf.InstanceID)})
	config := defaultRetryConfig
	config.Logger = logger
	return executeWithRetry(config, func() (*Connector, error) {
		return NewConnectorWithDb(username, password, host, port, dbname, usessl)
	})
}

func NewConnectorWithDbAndTokenWithRetryForever(username, password, token, host string, port int, dbname string, usessl bool) (*Connector, error) {
	// validate before entering the retry loop: a malformed token or database
	// name never becomes valid, and executeWithRetry would otherwise retry it
	// forever
	if err := ValidateBearerToken(token); err != nil {
		return nil, err
	}
	if err := validateDBName(dbname); err != nil {
		return nil, err
	}

	logger := dbLogger.WithFields(logrus.Fields{config.ReqIDKey: util.GetQidOwn(config.Conf.InstanceID)})
	config := defaultRetryConfig
	config.Logger = logger
	return executeWithRetry(config, func() (*Connector, error) {
		return NewConnectorWithDbAndToken(username, password, token, host, port, dbname, usessl)
	})
}
