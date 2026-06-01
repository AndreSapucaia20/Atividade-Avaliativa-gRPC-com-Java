# Atividade-Avaliativa-gRPC-com-Java
## Aluno

Nome: André Sapucaia de Araujo

RA: 10418734


## Funcionalidades

-  cadastrarLivro (Unary)

Cadastra um livro na biblioteca e valida ISBN duplicado.

-  listarLivrosPorAutor (Server Streaming)

Retorna todos os livros cadastrados para um determinado autor.

-  registrarEmprestimos (Client Streaming)

Recebe vários empréstimos enviados pelo cliente e retorna um resumo ao final.

-  chatBibliotecario (Bidirectional Streaming)

Permite uma conversa entre cliente e servidor com sugestões de livros baseadas em palavras-chave.

### Recursos adicionais

* Interceptor para log das chamadas
* Deadline de 10 segundos no cliente
* Autenticação via metadata (`auth-token`)

## Estrutura

```text
biblioteca-grpc/
├── pom.xml
└── src/main/
    ├── proto/
    │   └── biblioteca.proto
    └── java/br/mackenzie/biblioteca/
        ├── server/
        │   ├── ServidorBiblioteca.java
        │   ├── BibliotecaServiceImpl.java
        │   └── LogInterceptor.java
        └── client/
            └── ClienteBiblioteca.java
```

## Como executar

Compilar o projeto:

```bash
mvn clean package
```

Iniciar o servidor:

```bash
mvn exec:java -Dexec.mainClass="br.mackenzie.biblioteca.server.ServidorBiblioteca"
```

Executar o cliente:

```bash
mvn exec:java -Dexec.mainClass="br.mackenzie.biblioteca.client.ClienteBiblioteca"
```

## Testes

O cliente executa automaticamente os seguintes cenários:

* Cadastro de livros
* Consulta de livros por autor
* Consulta de autor inexistente
* Registro de empréstimos
* Chat com sugestões de leitura
* Tentativa de cadastro com ISBN duplicado

## Tecnologias utilizadas

* Java 17
* gRPC 1.68.1
* Protocol Buffers 3.25.5
* Maven
* Netty
