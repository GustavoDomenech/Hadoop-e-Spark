import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class LogMapperQ1
        extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable UM = new IntWritable(1);
    private final Text CHAVE_TOTAL = new Text("total");

    @Override
    protected void map(
            LongWritable chave,
            Text valor,
            Context contexto
    ) throws IOException, InterruptedException {

        String linha = valor.toString();

        String[] campos = linha.split(",", -1);

        if (campos.length != 5) {
            return;
        }

        if (campos[0].trim().equalsIgnoreCase("timestamp")) {
            return;
        }

        contexto.write(CHAVE_TOTAL, UM);
    }
}
