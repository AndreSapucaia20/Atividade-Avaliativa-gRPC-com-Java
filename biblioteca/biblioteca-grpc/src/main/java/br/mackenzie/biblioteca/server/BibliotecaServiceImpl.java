package br.mackenzie.biblioteca.server;

import br.mackenzie.biblioteca.*;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class BibliotecaServiceImpl extends BibliotecaServiceGrpc.BibliotecaServiceImplBase {

    // Acervo em memória: isbn -> Livro
    private final Map<String, Livro> acervo = new ConcurrentHashMap<>();
    private final AtomicInteger contadorId = new AtomicInteger(1);

    // Mapa palavra-chave -> sugestão de livro para o chat
    private final Map<String, String[]> sugestoes = new HashMap<>();

    public BibliotecaServiceImpl() {
        // Sugestões para o chat bidirecional: keyword -> {titulo, autor, motivo}
        sugestoes.put("aventura",   new String[]{"O Senhor dos Anéis",     "J.R.R. Tolkien",        "Aventura épica em um mundo fantástico"});
        sugestoes.put("romance",    new String[]{"Orgulho e Preconceito",   "Jane Austen",           "Clássico do romance inglês"});
        sugestoes.put("misterio",   new String[]{"O Nome da Rosa",          "Umberto Eco",           "Investigação em um mosteiro medieval"});
        sugestoes.put("terror",     new String[]{"It: A Coisa",             "Stephen King",          "O mestre do terror em sua obra-prima"});
        sugestoes.put("ficcao",     new String[]{"Fundação",                "Isaac Asimov",          "Ficção científica clássica sobre o futuro da humanidade"});
        sugestoes.put("historia",   new String[]{"Sapiens",                 "Yuval Noah Harari",     "História da humanidade de forma acessível"});
        sugestoes.put("filosofia",  new String[]{"O Mundo de Sofia",        "Jostein Gaarder",       "Introdução à filosofia ocidental"});
        sugestoes.put("tecnologia", new String[]{"Clean Code",              "Robert C. Martin",      "Boas práticas de desenvolvimento de software"});
        sugestoes.put("poesia",     new String[]{"Alguma Poesia",           "Carlos Drummond",       "Modernismo brasileiro em sua essência"});
        sugestoes.put("default",    new String[]{"O Guia do Mochileiro das Galáxias", "Douglas Adams", "Para quem busca qualquer coisa!"});
    }

    // ─── 1. UNARY — cadastrarLivro ────────────────────────────────────────────

    @Override
    public void cadastrarLivro(LivroRequest req, StreamObserver<LivroResponse> obs) {
        System.out.printf("[cadastrarLivro] titulo='%s' autor='%s' ano=%d isbn='%s'%n",
                req.getTitulo(), req.getAutor(), req.getAno(), req.getIsbn());

        // Validação básica
        if (req.getTitulo().isBlank() || req.getAutor().isBlank() || req.getIsbn().isBlank()) {
            obs.onError(Status.INVALID_ARGUMENT
                    .withDescription("Título, autor e ISBN são obrigatórios")
                    .asRuntimeException());
            return;
        }

        // ISBN duplicado
        if (acervo.containsKey(req.getIsbn())) {
            obs.onError(Status.ALREADY_EXISTS
                    .withDescription("Já existe um livro com ISBN: " + req.getIsbn())
                    .asRuntimeException());
            return;
        }

        String id = "LIV-" + contadorId.getAndIncrement();
        Livro livro = Livro.newBuilder()
                .setId(id)
                .setTitulo(req.getTitulo())
                .setAutor(req.getAutor())
                .setAno(req.getAno())
                .setIsbn(req.getIsbn())
                .build();

        acervo.put(req.getIsbn(), livro);

        LivroResponse resp = LivroResponse.newBuilder()
                .setId(id)
                .setStatus("SUCESSO")
                .setMensagem("Livro '" + req.getTitulo() + "' cadastrado com ID " + id)
                .build();

        obs.onNext(resp);
        obs.onCompleted();
        System.out.println("[cadastrarLivro] Livro cadastrado: " + id);
    }

    // ─── 2. SERVER STREAMING — listarLivrosPorAutor ───────────────────────────

    @Override
    public void listarLivrosPorAutor(AutorRequest req, StreamObserver<Livro> obs) {
        System.out.printf("[listarLivrosPorAutor] autor='%s'%n", req.getAutor());

        if (req.getAutor().isBlank()) {
            obs.onError(Status.INVALID_ARGUMENT
                    .withDescription("Nome do autor não pode ser vazio")
                    .asRuntimeException());
            return;
        }

        List<Livro> encontrados = acervo.values().stream()
                .filter(l -> l.getAutor().equalsIgnoreCase(req.getAutor()))
                .toList();

        if (encontrados.isEmpty()) {
            obs.onError(Status.NOT_FOUND
                    .withDescription("Nenhum livro encontrado para o autor: " + req.getAutor())
                    .asRuntimeException());
            return;
        }

        for (Livro livro : encontrados) {
            obs.onNext(livro);
            System.out.println("[listarLivrosPorAutor] Enviando: " + livro.getTitulo());
        }
        obs.onCompleted();
        System.out.printf("[listarLivrosPorAutor] Total enviado: %d livro(s)%n", encontrados.size());
    }

    // ─── 3. CLIENT STREAMING — registrarEmprestimos ───────────────────────────

    @Override
    public StreamObserver<EmprestimoRequest> registrarEmprestimos(StreamObserver<EmprestimoResumo> obs) {
        System.out.println("[registrarEmprestimos] Stream de empréstimos iniciado");
        Instant inicio = Instant.now();

        return new StreamObserver<>() {
            int total = 0;
            final List<String> erros = new ArrayList<>();

            @Override
            public void onNext(EmprestimoRequest req) {
                System.out.printf("[registrarEmprestimos] usuario='%s' livro_id='%s'%n",
                        req.getUsuario(), req.getLivroId());

                // Verifica se o livro existe no acervo
                boolean livroExiste = acervo.values().stream()
                        .anyMatch(l -> l.getId().equals(req.getLivroId()));

                if (!livroExiste) {
                    erros.add("Livro '" + req.getLivroId() + "' não encontrado para usuário " + req.getUsuario());
                } else {
                    total++;
                }
            }

            @Override
            public void onError(Throwable t) {
                System.out.println("[registrarEmprestimos] Erro: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                long ms = Duration.between(inicio, Instant.now()).toMillis();
                String tempo = ms + "ms";

                String msg = erros.isEmpty()
                        ? "Todos os empréstimos foram registrados com sucesso"
                        : total + " empréstimos registrados. Avisos: " + String.join("; ", erros);

                EmprestimoResumo resumo = EmprestimoResumo.newBuilder()
                        .setTotalEmprestimos(total)
                        .setTempoProcessamento(tempo)
                        .setMensagem(msg)
                        .build();

                obs.onNext(resumo);
                obs.onCompleted();
                System.out.printf("[registrarEmprestimos] Concluído: %d empréstimo(s) em %s%n", total, tempo);
            }
        };
    }

    // ─── 4. BIDIRECTIONAL STREAMING — chatBibliotecario ──────────────────────

    @Override
    public StreamObserver<ChatMensagem> chatBibliotecario(StreamObserver<ChatResposta> obs) {
        System.out.println("[chatBibliotecario] Chat iniciado");

        return new StreamObserver<>() {
            @Override
            public void onNext(ChatMensagem msg) {
                System.out.printf("[chatBibliotecario] usuario='%s' keyword='%s' mensagem='%s'%n",
                        msg.getUsuario(), msg.getKeyword(), msg.getMensagem());

                String keyword = msg.getKeyword().toLowerCase().trim();
                String[] sugestao = sugestoes.getOrDefault(keyword, sugestoes.get("default"));

                ChatResposta resposta = ChatResposta.newBuilder()
                        .setSugestaoTitulo(sugestao[0])
                        .setSugestaoAutor(sugestao[1])
                        .setMotivo("Baseado em '" + msg.getKeyword() + "': " + sugestao[2])
                        .build();

                obs.onNext(resposta);
            }

            @Override
            public void onError(Throwable t) {
                System.out.println("[chatBibliotecario] Erro: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                obs.onCompleted();
                System.out.println("[chatBibliotecario] Chat encerrado");
            }
        };
    }
}
