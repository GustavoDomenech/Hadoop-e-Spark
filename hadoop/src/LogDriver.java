import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class LogDriver {

    public static void main(String[] args) throws Exception {

        if (args.length != 3 && args.length != 4) {
            System.err.println(
                "Uso: LogDriver <q1|q2|q3> <entrada> <saida> [splitBytes]"
            );
            System.exit(2);
        }

        String consulta = args[0].toLowerCase();

        Configuration conf = new Configuration();

        Job job = Job.getInstance(
            conf,
            "Analise de Logs - " + consulta.toUpperCase()
        );

	job.setMapSpeculativeExecution(false);
	job.setReduceSpeculativeExecution(false);

        job.setJarByClass(LogDriver.class);

        // Seleciona o Mapper conforme a consulta
        if (consulta.equals("q1")) {
            job.setMapperClass(LogMapperQ1.class);

        } else if (consulta.equals("q2")) {
            job.setMapperClass(LogMapper.class);

	} else if (consulta.equals("q3")) {
	    job.setMapperClass(LogMapperQ3.class);

	} else {
            System.err.println("Consulta invalida: " + consulta);
            System.exit(2);
            return;
        }

        // Reducer compartilhado pelas consultas
        job.setReducerClass(LogReducer.class);

        // Tipos dos pares intermediários e finais
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

	// Configura o tamanho das divisões de entrada, se informado
	if (args.length == 4) {

    	long tamanhoSplit = Long.parseLong(args[3]);

    	if (tamanhoSplit <= 0) {
            throw new IllegalArgumentException(
                "O tamanho do split deve ser positivo."
            );
    	}

    	FileInputFormat.setMinInputSplitSize(
            job,
            tamanhoSplit
    	);

    	FileInputFormat.setMaxInputSplitSize(
            job,
            tamanhoSplit
    	);
	}


        // Define entrada e saída no HDFS
        FileInputFormat.addInputPath(
            job,
            new Path(args[1])
        );

        FileOutputFormat.setOutputPath(
            job,
            new Path(args[2])
        );

        System.exit(
            job.waitForCompletion(true) ? 0 : 1
        );
    }
}
