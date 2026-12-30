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

package log

import (
	"net/http"
	"reflect"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"github.com/taosdata/taoskeeper/infrastructure/config"
	"github.com/taosdata/taoskeeper/util"
)

func GinLog() gin.HandlerFunc {
	logger := GetLogger("WEB")

	return func(c *gin.Context) {
		qid := util.GetQid(c.GetHeader("X-QID"))

		logger := logger.WithFields(
			logrus.Fields{config.ReqIDKey: qid},
		)

		startTime := time.Now()
		c.Next()
		endTime := time.Now()
		latencyTime := endTime.Sub(startTime)
		reqMethod := c.Request.Method
		reqUri := c.Request.URL.EscapedPath()
		statusCode := c.Writer.Status()

		clientIP := c.ClientIP()

		if statusCode != 200 {
			logger.Errorf("finish request, status_code:%3d, latency:%v, client_ip:%s, method:%s, uri:%s", statusCode, latencyTime, clientIP, reqMethod, reqUri)
			return
		}
		logger.Debugf("finish request, status_code:%3d, latency:%v, client_ip:%s, method:%s, uri:%s", statusCode, latencyTime, clientIP, reqMethod, reqUri)
	}
}

func GinRecoverLog() gin.HandlerFunc {
	logger := GetLogger("WEB")
	// Gin's default recovery log can dump the raw request, including query credentials.
	return gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered any) {
		panicLogger := logger
		if reason := safePanicReason(recovered); reason != "" {
			panicLogger = logger.WithField("panic_reason", reason)
		}
		panicLogger.Errorf("panic handling %s %s (type %T)\n%s", c.Request.Method, c.Request.URL.EscapedPath(), recovered, debug.Stack())
		c.AbortWithStatus(http.StatusInternalServerError)
	})
}

func safePanicReason(recovered any) string {
	switch panicValue := recovered.(type) {
	case *runtime.TypeAssertionError:
		return "interface conversion failed"
	case *runtime.PanicNilError:
		return "panic called with nil argument"
	case runtime.Error:
		if reflect.TypeOf(panicValue).PkgPath() != "runtime" {
			return ""
		}
		switch reason := panicValue.Error(); reason {
		case "runtime error: invalid memory address or nil pointer dereference",
			"runtime error: integer divide by zero":
			return reason
		}
	}
	return ""
}
