
package bigdata.air;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class AirQualityTopZonesJob
        extends Configured implements Tool {

    public enum Counters {
        VALID_ZONES,
        INVALID_ZONES
    }


    public static class TopZonesMapper extends Mapper<
            LongWritable, Text, Text, Text> {

        @Override
        public void map(
                LongWritable key,
                Text value,
                Context context)
                throws IOException, InterruptedException {

            String[] t = value.toString().split("\t", -1);

            if (t.length != 13) {
                context.getCounter(Counters.INVALID_ZONES)
                        .increment(1);
                return;
            }

            try {
                String pollutant = t[2];
                String year = t[3];

                double meanAqi = Double.parseDouble(t[7]);
                double maxAqi = Double.parseDouble(t[8]);

                if (!Double.isFinite(meanAqi)
                        || !Double.isFinite(maxAqi)
                        || meanAqi < 0 || maxAqi < 0) {

                    context.getCounter(Counters.INVALID_ZONES)
                            .increment(1);
                    return;
                }

                String group = pollutant + "\t" + year;

                // Classement par AQI moyen

                context.write(
                        new Text(group + "\tMEAN_AQI"),
                        value);

                // Classement par AQI maximal

                context.write(
                        new Text(group + "\tMAX_AQI"),
                        value);

                context.getCounter(Counters.VALID_ZONES)
                        .increment(1);

            } catch (NumberFormatException e) {

                context.getCounter(Counters.INVALID_ZONES)
                        .increment(1);
            }
        }
    }


    public static class Zone {

        String line;
        double score;

        public Zone(String line, double score) {
            this.line = line;
            this.score = score;
        }
    }


    public static class TopZonesReducer extends Reducer<
            Text, Text, Text, Text> {

        @Override
        public void reduce(
                Text key,
                Iterable<Text> values,
                Context context)
                throws IOException, InterruptedException {

            int topN = context.getConfiguration()
                    .getInt("air.top.n", 15);

            boolean byMean =
                    key.toString().endsWith("\tMEAN_AQI");

            int scoreIndex = byMean ? 7 : 8;

            // Tri croissant : le plus petit score
            // est retire lorsque la file est pleine.

            Comparator<Zone> comparator =
                    Comparator.comparingDouble(
                                    (Zone z) -> z.score)
                            .thenComparing(z -> z.line);

            PriorityQueue<Zone> queue =
                    new PriorityQueue<>(comparator);

            for (Text value : values) {

                String line = value.toString();
                String[] t = line.split("\t", -1);

                double score =
                        Double.parseDouble(t[scoreIndex]);

                queue.offer(new Zone(line, score));

                if (queue.size() > topN) {
                    queue.poll();
                }
            }

            // Tri final par score decroissant

            List<Zone> ranking =
                    new ArrayList<>(queue);

            ranking.sort(comparator.reversed());

            int rank = 1;

            for (Zone zone : ranking) {

                context.write(
                        key,
                        new Text(rank + "\t" + zone.line));

                rank++;
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println(
                    "Usage: AirQualityTopZonesJob "
                            + "<input> <output>");
            return 1;
        }

        if (getConf().getInt("air.top.n", 15) <= 0) {
            System.err.println("air.top.n must be positive");
            return 1;
        }

        Job job = Job.getInstance(
                getConf(),
                "Air Quality Top Zones");

        job.setJarByClass(
                AirQualityTopZonesJob.class);

        job.setMapperClass(
                TopZonesMapper.class);

        job.setReducerClass(
                TopZonesReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(
                job, new Path(args[0]));

        FileOutputFormat.setOutputPath(
                job, new Path(args[1]));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args)
            throws Exception {

        System.exit(
                ToolRunner.run(
                        new AirQualityTopZonesJob(),
                        args));
    }
}
