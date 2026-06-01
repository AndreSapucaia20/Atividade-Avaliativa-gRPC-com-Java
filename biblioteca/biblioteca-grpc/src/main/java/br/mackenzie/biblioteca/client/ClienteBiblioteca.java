package br.mackenzie.biblioteca.client;

import br.mackenzie.biblioteca.*;
import io.grpc.*;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class ClienteBiblioteca {

    private static final String HOST  = "localhost";
    private static final int    PORTA = 50051;

    private final BibliotecaServiceGrpc.BibliotecaServiceBlockingStub bloqueante;
    private final BibliotecaServiceGrpc.BibliotecaServiceStub         assincrono;

    public ClienteBiblioteca(ManagedChannel canal) {
        // Bônus: adiciona token de autenticação via metadata em todas as chamadas
        ClientInterceptor authInterceptor = new ClientInterceptor() {
            @Override
            public <Req, Resp> ClientCall<Req, Resp> interceptCall(
                    MethodDescriptor<Req, Resp> method, CallOptions opts, Channel next) {
                return new ForwardingClientCall.SimpleForwardingClientCall<>(
                        next.newCall(method, opts.withDeadlineAfter(10, TimeUnit.SECONDS))) {
                    @Override
                    public void start(Listener<Resp> listener, Metadata headers) {
                        headers.put(
                            Metadata.Key.of("auth-token", Metadata.ASCII_STRING_MARSHALLER),
                            "token-mackenzie-2025"
                        );
                        super.start(listener, headers);
                    }
                };
            }
        };

        Channel canalComInterceptor = ClientInterceptors.intercept(canal, authInterceptor);
        bloqueante = BibliotecaServiceGrpc.newBlockingStub(canalComInterceptor);
        assincrono = BibliotecaServiceGrpc.newStub(canalComInterceptor);
    }

    // ─── TESTE 1: Cadastrar 3 livros (Unary) ─────────────────────────────────

    public void testarCadastrarLivros() {
        linha("TESTE 1 — Unary: cadastrarLivro (3 livros)");

        cadastrar("Dom Casmurro",             "Machado de Assis", 1899, "978-85-001");
        cadastrar("Memórias Póstumas",        "Machado de Assis", 1881, "978-85-002");
        cadastrar("1984",                     "George Orwell",    1949, "978-85-003");

        System.out.println();
    }

    private void cadastrar(String titulo, String autor, int ano, String isbn) {
        try {
            LivroRequest req = LivroRequest.newBuilder()
                    .setTitulo(titulo).setAutor(autor).setAno(ano).setIsbn(isbn)
                    .build();
            LivroResponse resp = bloqueante.cadastrarLivro(req);
            System.out.printf("  ✔ Cadastrado: [%s] %s — %s%n", resp.getId(), titulo, resp.getMensagem());
        } catch (StatusRuntimeException e) {
            System.out.printf("  ✘ Erro ao cadastrar '%s': %s%n", titulo, e.getStatus());
        }
    }

    // ─── TESTE 2: Listar livros de autor existente (Server Streaming) ─────────

    public void testarListarLivrosAutorExistente() {
        linha("TESTE 2 — Server Streaming: listarLivrosPorAutor (autor existente)");
        try {
            AutorRequest req = AutorRequest.newBuilder().setAutor("Machado de Assis").build();
            bloqueante.listarLivrosPorAutor(req).forEachRemaining(livro ->
                System.out.printf("  📚 [%s] %s (%d) — ISBN: %s%n",
                        livro.getId(), livro.getTitulo(), livro.getAno(), livro.getIsbn()));
        } catch (StatusRuntimeException e) {
            System.out.println("  ✘ Erro: " + e.getStatus());
        }
        System.out.println();
    }

    // ─── TESTE 3: Listar livros de autor inexistente (deve retornar NOT_FOUND) ─

    public void testarListarLivrosAutorInexistente() {
        linha("TESTE 3 — Server Streaming: listarLivrosPorAutor (autor inexistente)");
        try {
            AutorRequest req = AutorRequest.newBuilder().setAutor("Autor Inexistente").build();
            bloqueante.listarLivrosPorAutor(req).forEachRemaining(livro ->
                System.out.println("  📚 " + livro.getTitulo()));
        } catch (StatusRuntimeException e) {
            System.out.println("  ✔ Erro esperado: " + e.getStatus().getCode()
                    + " — " + e.getStatus().getDescription());
        }
        System.out.println();
    }

    // ─── TESTE 4: Registrar 5 empréstimos (Client Streaming) ─────────────────

    public void testarRegistrarEmprestimos() throws InterruptedException {
        linha("TESTE 4 — Client Streaming: registrarEmprestimos (5 empréstimos)");
        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<EmprestimoRequest> requestObserver = assincrono.registrarEmprestimos(
            new StreamObserver<>() {
                @Override
                public void onNext(EmprestimoResumo resumo) {
                    System.out.println("  📊 Total registrado : " + resumo.getTotalEmprestimos());
                    System.out.println("  ⏱  Tempo            : " + resumo.getTempoProcessamento());
                    System.out.println("  💬 Mensagem         : " + resumo.getMensagem());
                }
                @Override
                public void onError(Throwable t) {
                    System.out.println("  ✘ Erro: " + t.getMessage());
                    latch.countDown();
                }
                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            }
        );

        // Envia 5 empréstimos (os IDs LIV-1, LIV-2, LIV-3 foram cadastrados no teste 1)
        String[][] emprestimos = {
            {"Alice",   "LIV-1"},
            {"Bob",     "LIV-2"},
            {"Carlos",  "LIV-3"},
            {"Diana",   "LIV-1"},
            {"Eduardo", "LIV-2"}
        };

        for (String[] e : emprestimos) {
            requestObserver.onNext(EmprestimoRequest.newBuilder()
                    .setUsuario(e[0]).setLivroId(e[1]).build());
            System.out.printf("  → Enviando empréstimo: %s ← %s%n", e[0], e[1]);
        }

        requestObserver.onCompleted();
        latch.await(5, TimeUnit.SECONDS);
        System.out.println();
    }

    // ─── TESTE 5: Chat com 3 mensagens (Bidirectional Streaming) ─────────────

    public void testarChat() throws InterruptedException {
        linha("TESTE 5 — Bidirectional Streaming: chatBibliotecario (3 mensagens)");
        CountDownLatch latch = new CountDownLatch(1);

        StreamObserver<ChatMensagem> requestObserver = assincrono.chatBibliotecario(
            new StreamObserver<>() {
                @Override
                public void onNext(ChatResposta resp) {
                    System.out.println("  🤖 Sugestão: " + resp.getSugestaoTitulo()
                            + " — " + resp.getSugestaoAutor());
                    System.out.println("     Motivo  : " + resp.getMotivo());
                }
                @Override
                public void onError(Throwable t) {
                    System.out.println("  ✘ Erro: " + t.getMessage());
                    latch.countDown();
                }
                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            }
        );

        String[][] mensagens = {
            {"Ana",    "aventura",   "Quero um livro de aventura"},
            {"Bruno",  "tecnologia", "Algo sobre programação"},
            {"Carla",  "historia",   "Me fale sobre história"}
        };

        for (String[] m : mensagens) {
            requestObserver.onNext(ChatMensagem.newBuilder()
                    .setUsuario(m[0]).setKeyword(m[1]).setMensagem(m[2]).build());
            System.out.printf("  👤 %s: \"%s\" (keyword: %s)%n", m[0], m[2], m[1]);
        }

        requestObserver.onCompleted();
        latch.await(5, TimeUnit.SECONDS);
        System.out.println();
    }

    // ─── TESTE 6: ISBN duplicado (deve retornar ALREADY_EXISTS) ──────────────

    public void testarIsbnDuplicado() {
        linha("TESTE 6 — Unary: cadastrarLivro com ISBN duplicado");
        try {
            LivroRequest req = LivroRequest.newBuilder()
                    .setTitulo("Outro Livro").setAutor("Outro Autor")
                    .setAno(2020).setIsbn("978-85-001") // ISBN já cadastrado
                    .build();
            bloqueante.cadastrarLivro(req);
            System.out.println("  ✘ ERRO: deveria ter rejeitado ISBN duplicado!");
        } catch (StatusRuntimeException e) {
            System.out.println("  ✔ Erro esperado: " + e.getStatus().getCode()
                    + " — " + e.getStatus().getDescription());
        }
        System.out.println();
    }

    // ─── Utilidades ──────────────────────────────────────────────────────────

    private void linha(String titulo) {
        System.out.println("─".repeat(55));
        System.out.println("  " + titulo);
        System.out.println("─".repeat(55));
    }

    // ─── Main ─────────────────────────────────────────────────────────────────

    public static void main(String[] args) throws Exception {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress(HOST, PORTA)
                .usePlaintext()
                .build();

        ClienteBiblioteca cliente = new ClienteBiblioteca(canal);

        System.out.println("\n╔══════════════════════════════════════════════════════╗");
        System.out.println("║     SISTEMA DE GERENCIAMENTO DE BIBLIOTECA DIGITAL    ║");
        System.out.println("║                  — Testes gRPC —                     ║");
        System.out.println("╚══════════════════════════════════════════════════════╝\n");

        cliente.testarCadastrarLivros();
        cliente.testarListarLivrosAutorExistente();
        cliente.testarListarLivrosAutorInexistente();
        cliente.testarRegistrarEmprestimos();
        cliente.testarChat();
        cliente.testarIsbnDuplicado();

        canal.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        System.out.println("✅ Todos os testes concluídos.");
    }
}
