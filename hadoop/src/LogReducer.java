import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class LogReducer
        extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable resultado = new IntWritable();

    @Override
    protected void reduce(
            Text ip,
            Iterable<IntWritable> valores,
            Context contexto
    ) throws IOException, InterruptedException {

        int total = 0;

        //soma todas as ocorrências daquele ip
        for (IntWritable valor : valores) {
            total += valor.get();
        }

        resultado.set(total);

        //emite (ip, total)
        contexto.write(ip, resultado);
    }
}
