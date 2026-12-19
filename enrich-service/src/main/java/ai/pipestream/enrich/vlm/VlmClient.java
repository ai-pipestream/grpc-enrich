package ai.pipestream.enrich.vlm;

import ai.pipestream.document.v1.VlmStopReason;
import com.google.protobuf.ByteString;
import java.net.InetAddress;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;

/**
 * A single-shot completion client for a remote VLM server. Implementations
 * call the model server over HTTP; no model weights live in this process.
 */
public interface VlmClient {

  /**
   * Runs one completion.
   *
   * @param request what to send: model, prompt, image, generation
   *     parameters, extra headers, and the per-call timeout
   * @return the model's text response and why the model stopped writing it
   * @throws VlmException when the endpoint is unreachable, answers non-200,
   *     times out, or returns an unparseable or oversized body
   */
  VlmReply complete(VlmRequest request) throws VlmException;

  /** Releases what this client holds for itself (a connection pool of its
   * own); a no-op for one that shares the process's. */
  default void close() {}

  /**
   * Runs one completion with only a token cap: no sampling parameters and no
   * extra headers.
   *
   * @param model the model name to ask for, or null/empty for the endpoint's
   *     default model
   * @param prompt the instruction text
   * @param imageDataUri a {@code data:<mime>;base64,<bytes>} URI for vision
   *     calls, or null for text-only calls
   * @param maxTokens generation cap
   * @param timeout per-call timeout
   */
  default VlmReply complete(
      String model, String prompt, String imageDataUri, int maxTokens, Duration timeout)
      throws VlmException {
    return complete(new VlmRequest(model, prompt,
        imageDataUri == null ? null : new VlmImage.DataUri(imageDataUri), maxTokens,
        OptionalDouble.empty(), OptionalDouble.empty(), OptionalLong.empty(), List.of(),
        timeout));
  }

  /**
   * One chat-completions call.
   *
   * @param model the model name to ask for, or null/empty for the endpoint's
   *     default model
   * @param prompt the instruction text
   * @param image the picture for a vision call, or null for a text-only call
   * @param maxTokens generation cap (200 for descriptions, 2048 for
   *     code/formula, 4096 for chart tables, unless the caller overrides it)
   * @param temperature sampling temperature, sent only when present
   * @param topP nucleus-sampling mass, sent only when present
   * @param seed sampling seed, sent only when present
   * @param headers extra HTTP headers (credentials for the endpoint)
   * @param timeout per-attempt timeout, covering the response body too
   */
  record VlmRequest(
      String model,
      String prompt,
      VlmImage image,
      long maxTokens,
      OptionalDouble temperature,
      OptionalDouble topP,
      OptionalLong seed,
      List<Header> headers,
      Duration timeout) {}

  /**
   * One completion, decoded: the text, why the model stopped writing it, and
   * which model the endpoint says wrote it. This record is the one place a
   * chat-completions reply is read into; nothing downstream reaches back
   * into the reply. A reply that stopped at the token limit is cut short,
   * and only its stop reason says so; the text alone looks like any other.
   *
   * @param content the model's text response
   * @param finishReason the endpoint's {@code finish_reason}, verbatim; empty
   *     when the endpoint reported none
   * @param model the reply's own {@code model}: the model the endpoint says
   *     answered, which is not always the one the request named; empty when
   *     the endpoint reported none
   */
  record VlmReply(String content, Optional<String> finishReason, Optional<String> model) {

    /** The longest {@code finish_reason} kept. The known values are a word
     * or two; anything longer is not a reason and is not carried. */
    public static final int MAX_FINISH_REASON_CHARS = 64;

    /** The longest {@code model} kept: room for a GGUF path, not for a
     * reply that put something else in the field. */
    public static final int MAX_MODEL_CHARS = 512;

    /** A reply from an endpoint that did not say which model answered. */
    public VlmReply(String content, Optional<String> finishReason) {
      this(content, finishReason, Optional.empty());
    }

    /** A reply from an endpoint that reported no finish reason and no
     * model. */
    public static VlmReply of(String content) {
      return new VlmReply(content, Optional.empty(), Optional.empty());
    }

    /**
     * {@link #finishReason} classified the way docling classifies a VLM
     * response: OpenAI's {@code length} is the token limit, {@code stop} the
     * model's own end of text. UNSPECIFIED when none was reported or the
     * value has no class; {@link #finishReason} still carries it then.
     */
    public VlmStopReason stopReason() {
      return switch (finishReason.orElse("")) {
        case "length" -> VlmStopReason.VLM_STOP_REASON_LENGTH;
        case "stop", "end_of_sequence" -> VlmStopReason.VLM_STOP_REASON_END_OF_SEQUENCE;
        case "stop_sequence" -> VlmStopReason.VLM_STOP_REASON_STOP_SEQUENCE;
        case "content_filter" -> VlmStopReason.VLM_STOP_REASON_CONTENT_FILTERED;
        // vLLM's repetition detection ended the answer (docling #5621).
        case "repetition" -> VlmStopReason.VLM_STOP_REASON_REPETITION;
        default -> VlmStopReason.VLM_STOP_REASON_UNSPECIFIED;
      };
    }

    /** True when the reply stopped at the token limit, so its text is cut
     * short. */
    public boolean truncated() {
      return stopReason() == VlmStopReason.VLM_STOP_REASON_LENGTH;
    }
  }

  /**
   * The picture for a vision call. An ItemImage crop stays raw bytes until
   * the request body for its own call is built, so a document's crops are
   * never all base64-encoded and held at once.
   */
  sealed interface VlmImage {
    /** A complete {@code data:} URI, as an ImageRef from a producer that
     * predates {@code ImageRef.data} carries it inline. */
    record DataUri(String uri) implements VlmImage {}

    /** Raw image bytes from an ItemImage crop or from {@code ImageRef.data};
     * empty mimetype means PNG. */
    record Bytes(String mimetype, ByteString data) implements VlmImage {}
  }

  /**
   * One extra HTTP request header. The value is usually a credential, so
   * {@link #toString()} never prints it.
   */
  record Header(String name, String value) {
    @Override
    public String toString() {
      return name + ": [REDACTED]";
    }
  }

  /**
   * A failed VLM call. Always an item-level failure, never an RPC failure.
   *
   * <p><b>Safe message.</b> {@link #getMessage()} may quote what the endpoint
   * sent (a body snippet, a transport error that repeats a malformed status
   * line). {@link #safeMessage()} leaves that out; it is what a failure of a
   * caller-chosen endpoint may report back, so the service cannot be used to
   * read responses from hosts the caller could not reach itself.
   */
  final class VlmException extends Exception {
    private final String safeMessage;

    public VlmException(String message) {
      this(message, (Throwable) null);
    }

    public VlmException(String message, Throwable cause) {
      super(message, cause);
      this.safeMessage = message;
    }

    /**
     * A failure whose full message adds {@code endpointText}, text that came
     * from the endpoint, to {@code safeMessage}.
     */
    public VlmException(String safeMessage, String endpointText, Throwable cause) {
      super(endpointText == null || endpointText.isEmpty()
          ? safeMessage : safeMessage + ": " + endpointText, cause);
      this.safeMessage = safeMessage;
    }

    /** Whether the call ran out of time: the endpoint did not finish answering
     * within the per-call timeout, or did not accept a connection in time. */
    public boolean timedOut() {
      return getCause() instanceof HttpTimeoutException;
    }

    /** The message without anything the endpoint sent. */
    public String safeMessage() {
      return safeMessage;
    }
  }

  /** Builds a client bound to one endpoint URL. */
  @FunctionalInterface
  interface Factory {
    VlmClient create(String endpoint);

    /**
     * A client bound to {@code endpoint} whose calls connect to
     * {@code address} only, never resolving the endpoint's host again,
     * while still presenting that host name (Host header, TLS server name
     * and certificate check). A factory that cannot pin refuses, so a
     * caller-chosen endpoint is never called unpinned.
     *
     * @throws IllegalArgumentException when this factory cannot pin
     */
    default VlmClient createPinned(String endpoint, InetAddress address) {
      throw new IllegalArgumentException("this VLM client cannot pin an endpoint's address");
    }
  }
}
