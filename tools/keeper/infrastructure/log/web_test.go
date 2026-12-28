// Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

package log

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
)

func TestGinLog_StatusNot200_TriggersErrorPath(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()

	r.Use(func(c *gin.Context) {
		c.Status(http.StatusInternalServerError)
		c.Next()
	})
	r.Use(GinLog())

	r.GET("/err", func(c *gin.Context) {})

	req := httptest.NewRequest(http.MethodGet, "/err", nil)
	req.Header.Set("X-QID", "123")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d, want=%d", w.Code, http.StatusInternalServerError)
	}
}

func TestGinLog_Status200_TriggersDebugPath(t *testing.T) {
	var output bytes.Buffer
	originalOutput, originalLevel := logger.Out, logger.GetLevel()
	logger.SetOutput(&output)
	logger.SetLevel(logrus.DebugLevel)
	t.Cleanup(func() {
		logger.SetOutput(originalOutput)
		logger.SetLevel(originalLevel)
	})
	gin.SetMode(gin.TestMode)
	r := gin.New()

	r.Use(GinLog())
	r.GET("/ok", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/ok?token=request-test-token&db=audit", nil)
	req.Header.Set("X-QID", "456")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d, want=%d", w.Code, http.StatusOK)
	}
	assert.Contains(t, output.String(), "uri:/ok")
	assert.NotContains(t, output.String(), "token=")
	assert.NotContains(t, output.String(), "request-test-token")
	assert.NotContains(t, output.String(), "db=audit")
}

type credentialPanic struct{ error }

func (credentialPanic) RuntimeError() {}

func TestGinRecoverLog_RedactsRequestCredentials(t *testing.T) {
	var output bytes.Buffer
	original := logger.Out
	logger.SetOutput(&output)
	t.Cleanup(func() { logger.SetOutput(original) })
	gin.SetMode(gin.TestMode)
	for _, test := range []struct {
		name      string
		trigger   func()
		panicType string
		reason    string
	}{
		{
			name:      "string",
			trigger:   func() { panic("panic-test-token") },
			panicType: "string",
		},
		{
			name:      "custom runtime error",
			trigger:   func() { panic(credentialPanic{errors.New("error-test-token")}) },
			panicType: "log.credentialPanic",
		},
		{
			name: "nil pointer",
			trigger: func() {
				var address *int
				_ = *address
			},
			panicType: "runtime.errorString",
			reason:    "runtime error: invalid memory address or nil pointer dereference",
		},
		{
			name: "type assertion with a dynamic type",
			trigger: func() {
				structType := reflect.StructOf([]reflect.StructField{{
					Name: "Value",
					Type: reflect.TypeFor[string](),
					Tag:  `credential:"type-test-token"`,
				}})
				_ = reflect.Zero(structType).Interface().(string)
			},
			panicType: "*runtime.TypeAssertionError",
			reason:    "interface conversion failed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			output.Reset()
			router := gin.New()
			router.Use(GinLog(), GinRecoverLog())
			router.GET("/panic", func(c *gin.Context) { test.trigger() })

			request := httptest.NewRequest(http.MethodGet, "/panic?token=request-test-token&db=audit", nil)
			request.Header.Set("Authorization", "Bearer header-test-token")
			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)

			logged := output.String()
			assert.Equal(t, http.StatusInternalServerError, response.Code)
			assert.Contains(t, logged, "panic handling GET /panic (type "+test.panicType+")")
			assert.Contains(t, logged, "runtime/debug.Stack()")
			if test.reason == "" {
				assert.NotContains(t, logged, "panic_reason:")
			} else {
				assert.Contains(t, logged, "panic_reason:"+test.reason)
			}
			assert.NotContains(t, logged, "test-token")
			assert.NotContains(t, logged, "token=")
			assert.NotContains(t, logged, "db=audit")
		})
	}
}
