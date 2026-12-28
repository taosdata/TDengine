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

package api

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/taoskeeper/infrastructure/config"
	"github.com/taosdata/taoskeeper/process"
	"github.com/taosdata/taoskeeper/util"
)

func TestMonitoringReusesSeparateConnections(t *testing.T) {
	var mutex sync.Mutex
	reads := make(map[string]int)
	writes := make(map[string]int)
	adapter := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		var response string
		switch sql := strings.ToLower(strings.TrimSpace(string(body))); {
		case strings.HasPrefix(sql, "insert "):
			mutex.Lock()
			writes[request.RemoteAddr]++
			mutex.Unlock()
			response = `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[1]],"rows":1}`
		case strings.Contains(sql, "performance_schema.perf_queries"):
			mutex.Lock()
			reads[request.RemoteAddr]++
			mutex.Unlock()
			response = `{"code":0,"column_meta":[["count","INT",4]],"data":[[1]],"rows":1}`
		case strings.Contains(sql, "server_version"):
			response = `{"code":0,"column_meta":[["server_version()","VARCHAR",32]],"data":[["3.0.2.0"]],"rows":1}`
		default:
			response = `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[0]],"rows":1}`
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, response)
	}))
	t.Cleanup(adapter.Close)
	conf := &config.Config{}
	conf.TDengine.Host = "127.0.0.1"
	conf.TDengine.Port = adapter.Listener.Addr().(*net.TCPAddr).Port
	conf.Metrics.Database.Name = "log"
	previous := config.Conf
	config.Conf = conf
	t.Cleanup(func() { config.Conf = previous })
	store, err := process.NewMemoryStore(time.Minute)
	require.NoError(t, err)
	t.Cleanup(store.Close)
	reporter := NewReporter(conf)
	router := gin.New()
	reporter.Init(router)
	t.Cleanup(reporter.Close)
	node := NewNodeExporter(nil, store, reporter)
	router.GET("/metrics/v2", node.serveMetricsV2)

	for range 3 {
		result := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/report", strings.NewReader(`{"ts":"2026-11-24 00:00:00.000","cluster_id":"1","dnode_id":1}`))
		router.ServeHTTP(result, request)
		require.Equal(t, http.StatusOK, result.Code)
		result = httptest.NewRecorder()
		router.ServeHTTP(result, httptest.NewRequest(http.MethodGet, "/metrics/v2", nil))
		require.Equal(t, http.StatusOK, result.Code)
		require.Contains(t, result.Body.String(), "taosd_perf_slow_queries_total 1")
	}

	mutex.Lock()
	defer mutex.Unlock()
	assert.Len(t, writes, 1, fmt.Sprintf("write connections: %v", writes))
	assert.Len(t, reads, 1, fmt.Sprintf("query connections: %v", reads))
	for _, count := range writes {
		assert.Equal(t, 12, count)
	}
	for address, count := range reads {
		assert.Equal(t, 6, count)
		assert.NotContains(t, writes, address)
	}
}

func TestInsertSql_InjectionFieldsAreNeutralized(t *testing.T) {
	maliciousClusterID := "x (c) select col from otherdb.t --"
	maliciousEp := "e', 'c') values (now,'ready') otherdb.victim values (now, 1) d_info_z using d_info tags (1,'a','b"
	maliciousTs := "2026-09-15 00:00:00' OR '1'='1"

	suffix := util.ToValidTableName(maliciousClusterID + "1")

	// payloads containing single quotes must never appear verbatim in any statement
	assertPayloadNeutralized := func(sql string) {
		assert.NotContains(t, sql, maliciousEp)
		assert.NotContains(t, sql, maliciousTs)
		assert.NotContains(t, sql, "' OR '1'='1")
	}

	dnodeSql := insertDnodeSql(DnodeInfo{}, 1, maliciousEp, maliciousClusterID, maliciousTs)
	assert.True(t, strings.HasPrefix(dnodeSql, "insert into dnode_info_"+suffix+" using dnodes_info"))
	// dnode_ep is an nchar(255) tag and cluster_id an nchar(32) tag, so both are
	// truncated by runes (widths written out, not taken from the constants)
	assert.Contains(t, dnodeSql, "tags (1, '"+util.EscapeTruncRunes(maliciousEp, 255)+"', '"+util.EscapeTruncRunes(maliciousClusterID, 32)+"')")
	assert.Contains(t, dnodeSql, "values ('"+util.EscapeSQLString(maliciousTs)+"'")
	assertPayloadNeutralized(dnodeSql)

	sqls := insertClusterInfoSql(ClusterInfo{
		FirstEp: maliciousEp,
		Version: "3.4.0.0",
		Dnodes:  []Dnode{{DnodeID: 1, DnodeEp: maliciousEp, Status: "ready"}},
		Mnodes:  []Mnode{{MnodeID: 1, MnodeEp: maliciousEp, Role: "leader"}},
	}, maliciousClusterID, 1, maliciousTs)
	assert.Len(t, sqls, 3)
	assert.True(t, strings.HasPrefix(sqls[0], "insert into d_info_"+suffix+" "))
	assert.True(t, strings.HasPrefix(sqls[1], "insert into m_info_"+suffix+" "))
	assert.True(t, strings.HasPrefix(sqls[2], "insert into cluster_info_"+util.ToValidTableName(maliciousClusterID)+" "))
	for _, sql := range sqls {
		assertPayloadNeutralized(sql)
	}

	dataDirSqls := insertDataDirSql(DiskInfo{}, 1, maliciousEp, maliciousClusterID, maliciousTs)
	assert.Len(t, dataDirSqls, 2)
	for _, sql := range dataDirSqls {
		assertPayloadNeutralized(sql)
	}

	vgSqls := insertVgroupSql(VgroupInfo{DatabaseName: "db' --"}, 1, maliciousEp, maliciousClusterID, maliciousTs)
	for _, sql := range vgSqls {
		assert.NotContains(t, sql, "db' --")
		assertPayloadNeutralized(sql)
	}

	summarySql := insertLogSummary(LogInfo{}, 1, maliciousEp, maliciousClusterID, maliciousTs)
	assertPayloadNeutralized(summarySql)

	grantSql := insertGrantSql(GrantInfo{}, 1, maliciousClusterID, maliciousTs)
	assert.True(t, strings.HasPrefix(grantSql, "insert into grants_info_"+suffix+" "))
	assertPayloadNeutralized(grantSql)
}
