package io.rcktapp.api.service;

import io.forty11.j.utils.AutoWire;
import io.rcktapp.api.handler.firehose.FirehoseDb;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class ConfiguratorIncluderTest
{
    /** Configurator reflects over every Db field when loading config; a field it can't read breaks every Api. */
    @Test
    void firehoseDbFieldsCanBeReadByTheConfigLoader()
    {
        FirehoseDb db = new FirehoseDb();
        db.setName("firehoseDb");

        assertDoesNotThrow(() -> AutoWire.encode(new Configurator.ApiNamer(), new Configurator.ApiIncluder(), db));
    }
}
