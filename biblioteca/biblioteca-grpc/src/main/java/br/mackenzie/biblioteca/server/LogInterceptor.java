package br.mackenzie.biblioteca.server;

import io.grpc.*;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class LogInterceptor implements ServerInterceptor {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    @Override
    public <Req, Resp> ServerCall.Listener<Req> interceptCall(
            ServerCall<Req, Resp> call,
            Metadata headers,
            ServerCallHandler<Req, Resp> next) {

        String metodo = call.getMethodDescriptor().getBareMethodName();
        String hora = LocalDateTime.now().format(FMT);
        System.out.printf("[INTERCEPTOR %s] Chamada recebida: %s%n", hora, metodo);

        // Verifica token de autenticação (bônus)
        String token = headers.get(Metadata.Key.of("auth-token", Metadata.ASCII_STRING_MARSHALLER));
        if (token != null) {
            System.out.printf("[INTERCEPTOR] Token recebido: %s%n", token);
        }

        return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override
            public void close(Status status, Metadata trailers) {
                String horaFim = LocalDateTime.now().format(FMT);
                System.out.printf("[INTERCEPTOR %s] Chamada encerrada: %s | Status: %s%n",
                        horaFim, metodo, status.getCode());
                super.close(status, trailers);
            }
        }, headers);
    }
}
