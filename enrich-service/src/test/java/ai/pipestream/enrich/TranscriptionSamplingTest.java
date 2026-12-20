package ai.pipestream.enrich;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.document.v1.BaseTextItem;
import ai.pipestream.document.v1.CodeItem;
import ai.pipestream.document.v1.Document;
import ai.pipestream.document.v1.FormulaItem;
import ai.pipestream.document.v1.TextItemBase;
import ai.pipestream.enrich.engine.EndpointPolicy;
import ai.pipestream.enrich.v1.EnrichOptions;
import org.junit.jupiter.api.Test;

/**
 * A formula or a code block is copied, not composed: the call asks for the
 * most likely token each time. Left to the endpoint's defaults, Qwen samples
 * at 0.7, reads the same formula differently on each run, and ran one of them
 * to the token cap.
 */
class TranscriptionSamplingTest {

  @Test
  void formulaAndCode_areSentAtTemperatureZero() throws Exception {
    try (FakeVlmServer vlm = new FakeVlmServer();
        InProcessEnrich enrich = InProcessEnrich.start(EndpointPolicy.defaultOnly(vlm.url()))) {
      vlm.responder = body -> "x^2";
      Document document = Document.newBuilder()
          .setName("transcription")
          .addTexts(BaseTextItem.newBuilder().setFormula(FormulaItem.newBuilder()
              .setBase(TextItemBase.newBuilder().setSelfRef("#/texts/0").setText("x2"))))
          .addTexts(BaseTextItem.newBuilder().setCode(CodeItem.newBuilder()
              .setSelfRef("#/texts/1").setText("print( 1 )")))
          .build();
      InProcessEnrich.Collected result = enrich.run(EnrichOptions.newBuilder()
          .setDoFormulaEnrichment(true)
          .setDoCodeEnrichment(true)
          .setDocument(document)
          .build());

      assertThat(result.error()).isNull();
      assertThat(vlm.recorded()).hasSize(2).allSatisfy(request ->
          assertThat(request.body()).contains("\"temperature\":0.0"));
    }
  }
}
