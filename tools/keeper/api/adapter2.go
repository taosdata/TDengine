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

package api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	"github.com/taosdata/taoskeeper/db"
	"github.com/taosdata/taoskeeper/infrastructure/config"
	"github.com/taosdata/taoskeeper/infrastructure/log"
	"github.com/taosdata/taoskeeper/util"
)

var adapterLog = log.GetLogger("ADP")

type adapterReqType int

const (
	rest adapterReqType = iota
	ws
)

type Adapter struct {
	username  string
	token     string
	password  string
	host      string
	port      int
	usessl    bool
	conn      *db.Connector
	queryConn *db.Connector
	db        string
	dbOptions map[string]interface{}
	gm        *GeneralMetric
}

func NewAdapter(c *config.Config, gm *GeneralMetric) *Adapter {
	return &Adapter{
		username:  c.TDengine.Username,
		token:     c.TDengine.Token,
		password:  c.TDengine.Password,
		host:      c.TDengine.Host,
		port:      c.TDengine.Port,
		usessl:    c.TDengine.Usessl,
		db:        c.Metrics.Database.Name,
		dbOptions: c.Metrics.Database.Options,
		gm:        gm,
	}
}

func (a *Adapter) Init(c gin.IRouter) error {
	if err := a.createDatabase(); err != nil {
		return fmt.Errorf("create database error:%s", err)
	}
	if err := a.initConnect(); err != nil {
		return fmt.Errorf("init db connect error:%s", err)
	}
	return a.InitWithConnections(c, a.conn, a.conn)
}

func (a *Adapter) InitWithConnections(c gin.IRouter, writeConn, queryConn *db.Connector) error {
	a.conn = writeConn
	a.queryConn = queryConn
	if err := a.createTable(); err != nil {
		return fmt.Errorf("create table error:%s", err)
	}
	c.POST("/adapter_report", a.handleFunc())
	return nil
}

func (a *Adapter) handleFunc() gin.HandlerFunc {
	return func(c *gin.Context) {
		qid := util.GetQid(c.GetHeader("X-QID"))

		adapterLog := adapterLog.WithFields(
			logrus.Fields{config.ReqIDKey: qid},
		)

		if a.conn == nil {
			adapterLog.Error("no connection")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "no connection"})
			return
		}

		data, err := c.GetRawData()
		if err != nil {
			adapterLog.Errorf("get adapter report data error, msg:%s", err)
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("get adapter report data error. %s", err)})
			return
		}
		if adapterLog.Logger.IsLevelEnabled(logrus.TraceLevel) {
			adapterLog.Tracef("received adapter report data:%s", string(data))
		}

		var report AdapterReport
		if err = json.Unmarshal(data, &report); err != nil {
			adapterLog.Errorf("parse adapter report data error, data:%s, error:%s", string(data), err)
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("parse adapter report data error: %s", err)})
			return
		}
		sql := a.parseSql(report)
		adapterLog.Debugf("adapter report sql:%s", sql)

		if _, err = a.conn.Exec(c.Request.Context(), sql, qid); err != nil {
			adapterLog.Errorf("adapter report error, msg:%s", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		if len(report.ExtraMetrics) > 0 {
			err = a.gm.handleBatchMetrics(report.ExtraMetrics, qid)

			if err != nil {
				adapterLog.Errorf("process records error. msg:%s", err)
				c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("process records error. %s", err)})
				return
			}
		}
		c.JSON(http.StatusOK, gin.H{})
	}
}

func (a *Adapter) initConnect() error {
	conn, err := db.NewConnectorWithDbAndToken(a.username, a.password, a.token, a.host, a.port, a.db, a.usessl)
	if err != nil {
		adapterLog.Dup().Errorf("init db connect error, msg:%s", err)
		return err
	}
	a.conn = conn
	return nil
}

func (a *Adapter) parseSql(report AdapterReport) string {
	// reqType: 0: rest, 1: websocket
	restTbName := a.tableName(report.Endpoint, rest)
	wsTbName := a.tableName(report.Endpoint, ws)
	ts := time.Unix(report.Timestamp, 0).Format(time.RFC3339)
	metric := report.Metric
	escapedEndpoint := util.EscapeTrunc(report.Endpoint, 255)
	return fmt.Sprintf("insert into %s using adapter_requests tags ('%s', %d) "+
		"values('%s', %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d) "+
		"%s using adapter_requests tags ('%s', %d) "+
		"values('%s', %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d)",
		restTbName, escapedEndpoint, rest, ts, metric.RestTotal, metric.RestQuery, metric.RestWrite, metric.RestOther,
		metric.RestInProcess, metric.RestSuccess, metric.RestFail, metric.RestQuerySuccess, metric.RestQueryFail,
		metric.RestWriteSuccess, metric.RestWriteFail, metric.RestOtherSuccess, metric.RestOtherFail,
		metric.RestQueryInProcess, metric.RestWriteInProcess,
		wsTbName, escapedEndpoint, ws, ts, metric.WSTotal,
		metric.WSQuery, metric.WSWrite, metric.WSOther, metric.WSInProcess, metric.WSSuccess, metric.WSFail,
		metric.WSQuerySuccess, metric.WSQueryFail, metric.WSWriteSuccess, metric.WSWriteFail, metric.WSOtherSuccess,
		metric.WSOtherFail, metric.WSQueryInProcess, metric.WSWriteInProcess)
}

func (a *Adapter) tableName(endpoint string, reqType adapterReqType) string {
	var tbname string
	if reqType == rest {
		tbname = fmt.Sprintf("adapter_req_%s_%s", endpoint, "rest")
	} else {
		tbname = fmt.Sprintf("adapter_req_%s_%s", endpoint, "ws")
	}

	if len(tbname) <= util.MAX_TABLE_NAME_LEN {
		return util.ToValidTableName(tbname)
	} else {
		sum := md5.Sum([]byte(fmt.Sprintf("%s%d", endpoint, reqType)))
		return fmt.Sprintf("adapter_req_%s", hex.EncodeToString(sum[:]))
	}
}

func (a *Adapter) createDatabase() error {
	qid := util.GetQidOwn(config.Conf.InstanceID)

	adapterLog := adapterLog.WithFields(
		logrus.Fields{config.ReqIDKey: qid},
	)

	conn, err := db.NewConnectorWithDbAndTokenWithRetryForever(a.username, a.password, a.token, a.host, a.port, "", a.usessl)
	if err != nil {
		return fmt.Errorf("connect to database error, msg:%s", err)
	}
	defer func() { _ = conn.Close() }()
	sql := a.createDBSql()
	adapterLog.Infof("create database, sql:%s", sql)
	_, err = conn.ExecWithRetryForever(context.Background(), sql, util.GetQidOwn(config.Conf.InstanceID))
	if err != nil {
		adapterLog.Errorf("create database error, msg:%s", err)
		return err
	}

	return err
}

func (a *Adapter) createDBSql() string {
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("create database if not exists %s ", a.db))

	for k, v := range a.dbOptions {
		buf.WriteString(k)
		switch v := v.(type) {
		case string:
			buf.WriteString(fmt.Sprintf(" '%s'", v))
		default:
			buf.WriteString(fmt.Sprintf(" %v", v))
		}
		buf.WriteString(" ")
	}

	return buf.String()
}

var adapterTableSql = "create stable if not exists `adapter_requests` (" +
	"`ts` timestamp, " +
	"`total` int unsigned, " +
	"`query` int unsigned, " +
	"`write` int unsigned, " +
	"`other` int unsigned, " +
	"`in_process` int unsigned, " +
	"`success` int unsigned, " +
	"`fail` int unsigned, " +
	"`query_success` int unsigned, " +
	"`query_fail` int unsigned, " +
	"`write_success` int unsigned, " +
	"`write_fail` int unsigned, " +
	"`other_success` int unsigned, " +
	"`other_fail` int unsigned, " +
	"`query_in_process` int unsigned, " +
	"`write_in_process` int unsigned ) " +
	"tags (`endpoint` varchar(255), `req_type` tinyint unsigned )"

func (a *Adapter) createTable() error {
	if a.conn == nil {
		return errNoConnection
	}
	if _, err := a.conn.ExecWithRetryForever(context.Background(), adapterTableSql, util.GetQidOwn(config.Conf.InstanceID)); err != nil {
		return err
	}
	return a.alterSTable()
}

func (a *Adapter) alterSTable() error {
	qid := util.GetQidOwn(config.Conf.InstanceID)
	queryConn := a.queryConn
	if queryConn == nil {
		queryConn = a.conn
	}
	describe := "desc adapter_requests"
	if queryConn != a.conn {
		describe = fmt.Sprintf("desc `%s`.adapter_requests", strings.ReplaceAll(a.db, "`", "``"))
	}
	result, err := queryConn.QueryWithRetryForever(context.Background(), describe, qid)
	if err != nil {
		adapterLog.Errorf("desc stable adapter_requests error, msg:%v", err)
		return err
	}

	needAlterEndpoint := false
	for _, row := range result.Data {
		if row[0] == "endpoint" {
			if colLen, ok := row[2].(int32); ok {
				if colLen < 255 {
					needAlterEndpoint = true
				}
			} else {
				adapterLog.Errorf("unexpected type for endpoint length: %T", row[2])
				return fmt.Errorf("failed to get endpoint tag length: unexpected type/value %T (%v)", row[2], row[2])
			}
			break
		}
	}

	if needAlterEndpoint {
		alterSql := "alter stable adapter_requests modify tag endpoint varchar(255)"
		adapterLog.Info("alter endpoint tag to varchar(255)")
		if _, err := a.conn.ExecWithRetryForever(context.Background(), alterSql, qid); err != nil {
			adapterLog.Errorf("alter stable adapter_requests error, sql:%s, msg:%s", alterSql, err)
			return err
		}
	}

	return nil
}

type AdapterReport struct {
	Timestamp    int64             `json:"ts"`
	Metric       AdapterMetrics    `json:"metrics"`
	Endpoint     string            `json:"endpoint"`
	ExtraMetrics []StableArrayInfo `json:"extra_metrics"`
}

type AdapterMetrics struct {
	RestTotal          int `json:"rest_total"`
	RestQuery          int `json:"rest_query"`
	RestWrite          int `json:"rest_write"`
	RestOther          int `json:"rest_other"`
	RestInProcess      int `json:"rest_in_process"`
	RestSuccess        int `json:"rest_success"`
	RestFail           int `json:"rest_fail"`
	RestQuerySuccess   int `json:"rest_query_success"`
	RestQueryFail      int `json:"rest_query_fail"`
	RestWriteSuccess   int `json:"rest_write_success"`
	RestWriteFail      int `json:"rest_write_fail"`
	RestOtherSuccess   int `json:"rest_other_success"`
	RestOtherFail      int `json:"rest_other_fail"`
	RestQueryInProcess int `json:"rest_query_in_process"`
	RestWriteInProcess int `json:"rest_write_in_process"`
	WSTotal            int `json:"ws_total"`
	WSQuery            int `json:"ws_query"`
	WSWrite            int `json:"ws_write"`
	WSOther            int `json:"ws_other"`
	WSInProcess        int `json:"ws_in_process"`
	WSSuccess          int `json:"ws_success"`
	WSFail             int `json:"ws_fail"`
	WSQuerySuccess     int `json:"ws_query_success"`
	WSQueryFail        int `json:"ws_query_fail"`
	WSWriteSuccess     int `json:"ws_write_success"`
	WSWriteFail        int `json:"ws_write_fail"`
	WSOtherSuccess     int `json:"ws_other_success"`
	WSOtherFail        int `json:"ws_other_fail"`
	WSQueryInProcess   int `json:"ws_query_in_process"`
	WSWriteInProcess   int `json:"ws_write_in_process"`
}
