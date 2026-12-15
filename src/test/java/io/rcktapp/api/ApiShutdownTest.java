package io.rcktapp.api;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

class ApiShutdownTest
{
    @Test
    void everyDbIsShutDownEvenIfOneFails()
    {
        Db failing = Mockito.mock(Db.class);
        Db firehose = Mockito.mock(Db.class);
        doThrow(new RuntimeException("pool close failed")).when(failing).shutdown();

        Api api = new Api();
        api.setDbs(new ArrayList<>(List.of(failing, firehose)));

        api.shutdown();

        verify(failing).shutdown();
        verify(firehose).shutdown();
    }
}
