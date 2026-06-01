package br.mackenzie.biblioteca.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;

public class ServidorBiblioteca {

    private static final int PORTA = 50051;

    public static void main(String[] args) throws Exception {
        BibliotecaServiceImpl servico = new BibliotecaServiceImpl();
        LogInterceptor interceptor = new LogInterceptor();

        Server servidor = ServerBuilder.forPort(PORTA)
                .addService(ServerInterceptors.intercept(servico, interceptor))
                .build();

        servidor.start();
        System.out.println("======================================");
        System.out.println("  Servidor Biblioteca iniciado");
        System.out.println("  Porta: " + PORTA);
        System.out.println("======================================");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Encerrando servidor...");
            servidor.shutdown();
        }));

        servidor.awaitTermination();
    }
}
