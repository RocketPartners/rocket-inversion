package io.rcktapp.api.service;

import io.rcktapp.api.Api;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Vector;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

class ServiceDestroyTest
{
    @Test
    void destroyShutsDownEveryApiEvenIfOneFails()
    {
        Api failing = Mockito.mock(Api.class);
        Api other = Mockito.mock(Api.class);
        doThrow(new RuntimeException("boom")).when(failing).shutdown();

        Service service = new Service();
        service.apis = new Vector<>(java.util.List.of(failing, other));

        service.destroy();

        verify(failing).shutdown();
        verify(other).shutdown();
    }
}
