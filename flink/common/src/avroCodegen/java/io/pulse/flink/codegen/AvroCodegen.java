package io.pulse.flink.codegen;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import org.apache.avro.Schema;
import org.apache.avro.compiler.specific.SpecificCompiler;
import org.apache.avro.generic.GenericData;

/**
 * Generates SpecificRecord classes from Avro schema files with avro-compiler (the library behind
 * avro-tools' {@code compile -string schema}, without avro-tools' bundled CLI dependencies).
 *
 * <p>Usage: {@code AvroCodegen <output dir> <schema file>...}. The files share one parser, in the
 * order given, so a later schema can refer to a named type defined by an earlier one. Strings are
 * generated as {@link String}, as with {@code -string}.
 */
public final class AvroCodegen {
  private AvroCodegen() {}

  public static void main(String[] args) throws IOException {
    if (args.length < 2) {
      throw new IllegalArgumentException("usage: AvroCodegen <output dir> <schema file>...");
    }
    File out = new File(args[0]);
    Schema.Parser parser = new Schema.Parser();
    for (String path : Arrays.asList(args).subList(1, args.length)) {
      File src = new File(path);
      SpecificCompiler compiler = new SpecificCompiler(parser.parse(src));
      compiler.setStringType(GenericData.StringType.String);
      compiler.compileToDestination(src, out);
    }
  }
}
