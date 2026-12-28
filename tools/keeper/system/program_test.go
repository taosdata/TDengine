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

package system

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kardianos/service"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/taosdata/taoskeeper/db"
	"github.com/taosdata/taoskeeper/infrastructure/config"
	"github.com/taosdata/taoskeeper/util"
)

func TestTransferTokenExitStatus(t *testing.T) {
	const childConfig = "TAOS_KEEPER_TEST_TRANSFER_CONFIG"
	const childDrop = "TAOS_KEEPER_TEST_DROP"
	if configPath := os.Getenv(childConfig); configPath != "" {
		os.Args = []string{os.Args[0], "--config", configPath}
		if os.Getenv(childDrop) == "true" {
			os.Args = append(os.Args, "--drop", "old_taosd_metric_stables")
		} else {
			os.Args = append(os.Args, "--transfer", "old_taosd_metric",
				"--fromTime", time.Now().Add(-time.Hour).Format(time.RFC3339))
		}
		Init()
		t.Fatal("command mode should exit")
	}

	const token = "transfer-test-token"
	for _, test := range []struct {
		name     string
		code     int
		wantExit int
		drop     bool
		write    bool
	}{
		{name: "missing token", code: 0x0349, wantExit: 1},
		{name: "expired token", code: 0x034D, wantExit: 1},
		{name: "ordinary SQL error", code: 0x2600, wantExit: 0},
		{name: "schemaless write rejected", write: true, wantExit: 1},
		{name: "drop with expired token", code: 0x034D, drop: true, wantExit: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var writeCalls atomic.Int32
			adapter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer "+token, r.Header.Get("Authorization"))
				if test.write {
					if r.URL.Path == "/influxdb/v1/write" {
						writeCalls.Add(1)
						http.Error(w, "credential rejected: "+token, http.StatusInternalServerError)
						return
					}
					query, err := io.ReadAll(r.Body)
					if assert.NoError(t, err) && strings.Contains(string(query), "from vgroups_info") {
						fmt.Fprint(w, `{"code":0,"column_meta":[["cluster_id","VARCHAR",64],["vgroup_id","INT",4],["database_name","VARCHAR",64],["tables_num","INT",4],["ts","TIMESTAMP",8]],"data":[["cluster",1,"test",2,"2024-01-01T00:00:00.000Z"]],"rows":1}`)
						return
					}
					fmt.Fprint(w, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[],"rows":0}`)
					return
				}
				fmt.Fprintf(w, `{"code":%d,"desc":"error for %s"}`, test.code, token)
			}))
			defer adapter.Close()
			host, port, err := net.SplitHostPort(adapter.Listener.Addr().String())
			require.NoError(t, err)
			dir := t.TempDir()
			configPath := filepath.Join(dir, "keeper.toml")
			settings := fmt.Sprintf("[tdengine]\nhost = %q\nport = %s\ntoken = %q\nusessl = false\n[log]\npath = %q\n", host, port, token, dir)
			require.NoError(t, os.WriteFile(configPath, []byte(settings), 0600))

			testBinary, err := os.Executable()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, testBinary, "-test.run=^TestTransferTokenExitStatus$")
			command.Env = append(os.Environ(), childConfig+"="+configPath,
				fmt.Sprintf("%s=%t", childDrop, test.drop), "TAOS_KEEPER_TDENGINE_TOKEN="+token)
			output, err := command.CombinedOutput()
			require.NoError(t, ctx.Err())
			if test.wantExit == 0 {
				require.NoError(t, err, "%s", output)
				require.Contains(t, string(output), "transfer all old taosd metric success!!")
				return
			}
			var exitError *exec.ExitError
			require.ErrorAs(t, err, &exitError, "%s", output)
			require.Equal(t, test.wantExit, exitError.ExitCode(), "%s", output)
			if test.drop {
				require.Contains(t, string(output), "drop old taosd metric stables failed")
				require.NotContains(t, string(output), "drop old taosd metric stables success!!")
			} else {
				require.Contains(t, string(output), "transfer old taosd metric failed")
				require.NotContains(t, string(output), "transfer all old taosd metric success!!")
			}
			if test.write {
				require.Positive(t, writeCalls.Load())
				require.Contains(t, string(output), "unexpected status code 500")
			}
			require.NotContains(t, string(output), token)
		})
	}
}

func TestInit(t *testing.T) {
	database := fmt.Sprintf("keeper_init_test_%d", time.Now().UnixNano())
	viper.Set("metrics.database.name", database)
	t.Cleanup(func() { viper.Set("metrics.database.name", nil) })
	server, stopMonitoring := Init()
	t.Cleanup(stopMonitoring)
	require.Equal(t, database, config.Conf.Metrics.Database.Name)
	assert.NotNil(t, server)
	defer func() {
		if memoryStore != nil {
			memoryStore.Close()
		}
	}()

	conn, err := db.NewConnectorWithDb(config.Conf.TDengine.Username, config.Conf.TDengine.Password, config.Conf.TDengine.Host, config.Conf.TDengine.Port, config.Conf.Metrics.Database.Name, config.Conf.TDengine.Usessl)
	assert.NoError(t, err)
	defer conn.Close()

	_, err = conn.Query(context.Background(), fmt.Sprintf("drop database if exists %s", database), util.GetQidOwn(config.Conf.InstanceID))
	assert.NoError(t, err)
}

func Test_program(t *testing.T) {
	server := &http.Server{}
	prg := newProgram(server)
	svcConfig := &service.Config{
		Name:        "taoskeeper",
		DisplayName: "taoskeeper",
		Description: "taosKeeper is a tool for TDengine that exports monitoring metrics",
	}
	svc, err := service.New(prg, svcConfig)
	assert.NoError(t, err)

	err = prg.Start(svc)
	assert.NoError(t, err)

	time.Sleep(100 * time.Millisecond)

	err = prg.Stop(svc)
	assert.NoError(t, err)
}

func Test_program_Start_HTTP(t *testing.T) {
	if config.Conf == nil {
		config.InitConfig()
	}

	server := &http.Server{
		Addr: "127.0.0.1:6662",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/check_health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}),
	}
	prg := newProgram(server)

	svcConfig := &service.Config{
		Name:        "taoskeeper",
		DisplayName: "taoskeeper",
		Description: "taosKeeper is a tool for TDengine that exports monitoring metrics",
	}
	svc, err := service.New(prg, svcConfig)
	assert.NoError(t, err)

	err = prg.Start(svc)
	assert.NoError(t, err)

	time.Sleep(100 * time.Millisecond)

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + server.Addr + "/check_health")
	assert.NoError(t, err)
	if err == nil {
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	}

	server.Shutdown(context.Background())
}

func Test_program_Start_HTTPS(t *testing.T) {
	certFile := "test_cert.pem"
	keyFile := "test_key.pem"
	defer os.Remove(certFile)
	defer os.Remove(keyFile)

	err := generateTestCert(certFile, keyFile)
	assert.NoError(t, err)

	if config.Conf == nil {
		config.InitConfig()
	}

	origConf := config.Conf
	defer func() { config.Conf = origConf }()

	config.Conf.SSL.Enable = true
	config.Conf.SSL.CertFile = certFile
	config.Conf.SSL.KeyFile = keyFile

	server := &http.Server{
		Addr: "127.0.0.1:6663",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/check_health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}),
	}
	prg := newProgram(server)

	svcConfig := &service.Config{
		Name:        "taoskeeper",
		DisplayName: "taoskeeper",
		Description: "taosKeeper is a tool for TDengine that exports monitoring metrics",
	}
	svc, err := service.New(prg, svcConfig)
	assert.NoError(t, err)

	err = prg.Start(svc)
	assert.NoError(t, err)

	time.Sleep(100 * time.Millisecond)

	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	resp, err := client.Get("https://" + server.Addr + "/check_health")
	assert.NoError(t, err)
	if err == nil {
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	}

	server.Shutdown(context.Background())
}

func generateTestCert(certFile, keyFile string) error {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}

	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return err
	}

	certOut, err := os.Create(certFile)
	if err != nil {
		return err
	}
	defer certOut.Close()
	if err := pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes}); err != nil {
		return err
	}

	keyOut, err := os.Create(keyFile)
	if err != nil {
		return err
	}
	defer keyOut.Close()
	privBytes := x509.MarshalPKCS1PrivateKey(priv)
	if err := pem.Encode(keyOut, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: privBytes}); err != nil {
		return err
	}
	return nil
}
