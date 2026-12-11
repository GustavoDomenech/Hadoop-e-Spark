import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class LogMapperQ3
        extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable UM = new IntWritable(1);
    private final Text statusSaida = new Text();

    @Override
    protected void map(
            LongWritable chave,
            Text valor,
            Context contexto
    ) throws IOException, InterruptedException {

        String linha = valor.toString();

        // Separa os campos do CSV
        String[] campos = linha.split(",", -1);

        // Ignora linhas invalidas ou incompletas
        if (campos.length != 5) {
            return;
        }

        // Ignora o cabecalho
        if (campos[0].trim().equalsIgnoreCase("timestamp")) {
            return;
        }

        // O status HTTP esta na quarta coluna
        String status = campos[3].trim();

        if (status.isEmpty()) {
            return;
        }

        // Emite (status, 1)
        statusSaida.set(status);
        contexto.write(statusSaida, UM);
    }
}
