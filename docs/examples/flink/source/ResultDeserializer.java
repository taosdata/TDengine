/* SPDX-License-Identifier: AGPL-3.0-or-later */
package com.taosdata.flink.example;

import com.taosdata.flink.source.entity.SplitResultRecord;
import com.taosdata.jdbc.tmq.Deserializer;
import com.taosdata.jdbc.tmq.DeserializerException;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;

public class ResultDeserializer implements Deserializer<ResultBean>, ResultTypeQueryable<ResultBean> {
    private final ResultSourceDeserialization sourceDeserializer = new ResultSourceDeserialization();

    @Override public ResultBean deserialize(ResultSet data, String topic, String dbName)
            throws DeserializerException, SQLException {
        if (data.getMetaData().getColumnCount() != 7) {
            throw new SQLException("Topic must select ts, current, voltage, phase, location, groupid, tbname");
        }
        SplitResultRecord record = new SplitResultRecord(data.getMetaData());
        for (int i = 1; i <= 7; i++) record.addObject(data.getObject(i));
        return sourceDeserializer.convert(record);
    }

    @Override public TypeInformation<ResultBean> getProducedType() {
        return TypeInformation.of(ResultBean.class);
    }
}
