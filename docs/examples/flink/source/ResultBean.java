/* SPDX-License-Identifier: AGPL-3.0-or-later */
package com.taosdata.flink.example;

import java.io.Serializable;
import java.sql.Timestamp;

/** Matches ts, current, voltage, phase, location, groupid, tbname in that order. */
public class ResultBean implements Serializable {
    private static final long serialVersionUID = 1L;
    public Timestamp ts;
    public Float current;
    public Integer voltage;
    public Float phase;
    public String location;
    public Integer groupid;
    public String tbname;

    public ResultBean() {}
    public Timestamp getTs() { return ts; }
    public Float getCurrent() { return current; }
    public Integer getVoltage() { return voltage; }
    public Float getPhase() { return phase; }
    public String getLocation() { return location; }
    public Integer getGroupid() { return groupid; }
    public String getTbname() { return tbname; }
}
