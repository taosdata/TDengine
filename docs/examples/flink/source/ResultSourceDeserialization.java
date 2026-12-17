/* SPDX-License-Identifier: AGPL-3.0-or-later */
package com.taosdata.flink.example;

import com.taosdata.flink.source.entity.SplitResultRecord;
import com.taosdata.flink.source.serializable.TDengineRecordDeserialization;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;

public class ResultSourceDeserialization implements TDengineRecordDeserialization<ResultBean> {
    private static final long serialVersionUID = 1L;

    @Override public ResultBean convert(SplitResultRecord record) throws SQLException {
        List<Object> fields = record.getSourceRecordList();
        if (fields.size() != 7) throw new SQLException("Expected seven fields in the documented order");
        ResultBean value = new ResultBean();
        value.ts = (Timestamp) fields.get(0);
        value.current = fields.get(1) == null ? null : ((Number) fields.get(1)).floatValue();
        value.voltage = fields.get(2) == null ? null : ((Number) fields.get(2)).intValue();
        value.phase = fields.get(3) == null ? null : ((Number) fields.get(3)).floatValue();
        value.location = text(fields.get(4));
        value.groupid = fields.get(5) == null ? null : ((Number) fields.get(5)).intValue();
        value.tbname = text(fields.get(6));
        return value;
    }

    private static String text(Object value) {
        if (value == null) return null;
        return value instanceof byte[] ? new String((byte[]) value, StandardCharsets.UTF_8) : value.toString();
    }

    @Override public TypeInformation<ResultBean> getProducedType() {
        return TypeInformation.of(ResultBean.class);
    }
}
