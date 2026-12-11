import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class LogMapper
        extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable UM = new IntWritable(1);
    private final Text ipSaida = new Text();

    @Override
    protected void map(
            LongWritable chave,
            Text valor,
            Context contexto
    ) throws IOException, InterruptedException {

        String linha = valor.toString();

        // Separa os campos do CSV
        String[] campos = linha.split(",", -1);

        // Ignora linhas inválidas ou incompletas
        if (campos.length != 5) {
            return;
        }

        // Ignora o cabeçalho
        if (campos[0].trim().equalsIgnoreCase("timestamp")) {
            return;
        }

        // O IP está na segunda coluna
        String ip = campos[1].trim();

        if (ip.isEmpty()) {
            return;
        }

        // Emite (IP, 1)
        ipSaida.set(ip);
        contexto.write(ipSaida, UM);
    }
}
