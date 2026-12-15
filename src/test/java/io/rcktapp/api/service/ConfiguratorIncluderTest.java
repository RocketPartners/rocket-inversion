package io.rcktapp.api.service;

import io.forty11.j.J;
import io.rcktapp.api.handler.firehose.FirehoseDb;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class ConfiguratorIncluderTest
{
    /** Configurator reflects over every Db field when loading config; a field it can't read breaks every Api. */
    @Test
    void firehoseDbFieldsCanBeReadByTheConfigLoader()
    {
        Configurator.ApiIncluder includer = new Configurator.ApiIncluder();
        for (Object f : J.getFields(FirehoseDb.class))
        {
            Field field = (Field) f;
            assertDoesNotThrow(() -> includer.include(field), field.getName());
        }
    }
}
