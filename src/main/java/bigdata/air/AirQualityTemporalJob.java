
package bigdata.air;

import java.io.IOException;
import java.time.LocalDate;
import java.util.Locale;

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

public class AirQualityTemporalJob
        extends Configured implements Tool {

    public enum Counters {
        VALID_DAYS,
        INVALID_DAYS
    }

    // ==========================================
    // MAPPER
    // ==========================================

    public static class TemporalMapper extends Mapper<
            LongWritable, Text, Text, AirStatsWritable> {

        @Override
        public void map(
                LongWritable key,
                Text value,
                Context context)
                throws IOException, InterruptedException {

            String[] t = value.toString().split("\t", -1);

            if (t.length != 13) {
                context.getCounter(Counters.INVALID_DAYS)
                        .increment(1);
                return;
            }

            try {

                String state = t[0];
                String county = t[1];
                String pollutant = t[2];

                LocalDate date = LocalDate.parse(t[3]);

                long count = Long.parseLong(t[4]);

                double mean = Double.parseDouble(t[5]);
                double max = Double.parseDouble(t[6]);

                double meanAqi = Double.parseDouble(t[7]);
                int maxAqi = Integer.parseInt(t[8]);

                double lat = Double.parseDouble(t[11]);
                double lon = Double.parseDouble(t[12]);

                if (count <= 0
                        || !Double.isFinite(mean)
                        || !Double.isFinite(max)
                        || !Double.isFinite(meanAqi)
                        || !Double.isFinite(lat)
                        || !Double.isFinite(lon)
                        || mean < 0 || max < 0
                        || meanAqi < 0 || maxAqi < 0
                        || Math.abs(lat) > 90
                        || Math.abs(lon) > 180) {

                    context.getCounter(Counters.INVALID_DAYS)
                            .increment(1);
                    return;
                }

                AirStatsWritable stats =
                        new AirStatsWritable();

                // Reconstruction des sommes ponderees

                stats.count = count;
                stats.sumMean = mean * count;
                stats.maxValue = max;

                stats.sumAqi =
                        Math.round(meanAqi * count);

                stats.maxAqi = maxAqi;

                // Un seul depassement par jour et zone

                stats.above100 = maxAqi > 100 ? 1 : 0;
                stats.above150 = maxAqi > 150 ? 1 : 0;

                stats.sumLat = lat * count;
                stats.sumLon = lon * count;

                String year =
                        Integer.toString(date.getYear());

                String month = String.format(
                        Locale.US,
                        "%04d-%02d",
                        date.getYear(),
                        date.getMonthValue());

                String zone =
                        state + "\t"
                                + county + "\t"
                                + pollutant + "\t";

                // Agregation annuelle par comte

                context.write(
                        new Text("YEAR\t" + zone + year),
                        stats);

                // Agregation mensuelle par comte

                context.write(
                        new Text("MONTH\t" + zone + month),
                        stats);

                // Agregation mensuelle globale

                context.write(
                        new Text(
                                "GLOBAL_MONTH\tALL\tALL\t"
                                        + pollutant + "\t" + month),
                        stats);

                // Agregation annuelle globale

                context.write(
                        new Text(
                                "GLOBAL_YEAR\tALL\tALL\t"
                                        + pollutant + "\t" + year),
                        stats);

                context.getCounter(Counters.VALID_DAYS)
                        .increment(1);

            } catch (IllegalArgumentException
                     | java.time.DateTimeException e) {

                context.getCounter(Counters.INVALID_DAYS)
                        .increment(1);
            }
        }
    }

    // ==========================================
    // COMBINER
    // ==========================================

    public static class TemporalCombiner extends Reducer<
            Text, AirStatsWritable,
            Text, AirStatsWritable> {

        @Override
        public void reduce(
                Text key,
                Iterable<AirStatsWritable> values,
                Context context)
                throws IOException, InterruptedException {

            AirStatsWritable total =
                    new AirStatsWritable();

            for (AirStatsWritable value : values) {
                total.merge(value);
            }

            context.write(key, total);
        }
    }

    // ==========================================
    // REDUCER
    // ==========================================

    public static class TemporalReducer extends Reducer<
            Text, AirStatsWritable, Text, Text> {

        @Override
        public void reduce(
                Text key,
                Iterable<AirStatsWritable> values,
                Context context)
                throws IOException, InterruptedException {

            AirStatsWritable total =
                    new AirStatsWritable();

            for (AirStatsWritable value : values) {
                total.merge(value);
            }

            if (total.count == 0) {
                return;
            }

            String result = String.format(
                    Locale.US,
                    "%d\t%.6f\t%.6f\t%.4f\t%d\t%d\t%d\t%.6f\t%.6f",

                    total.count,
                    total.getMean(),
                    total.maxValue,
                    total.getMeanAqi(),
                    total.maxAqi,
                    total.above100,
                    total.above150,
                    total.getMeanLat(),
                    total.getMeanLon()
            );

            context.write(key, new Text(result));
        }
    }

    // ==========================================
    // CONFIGURATION
    // ==========================================

    @Override
    public int run(String[] args) throws Exception {

        if (args.length != 2) {

            System.err.println(
                    "Usage: AirQualityTemporalJob "
                            + "<input> <output>");

            return 1;
        }

        Job job = Job.getInstance(
                getConf(),
                "Air Quality Temporal Analysis");

        job.setJarByClass(
                AirQualityTemporalJob.class);

        job.setMapperClass(
                TemporalMapper.class);

        if (getConf().getBoolean(
                "air.combiner.enabled", true)) {

            job.setCombinerClass(
                    TemporalCombiner.class);
        }

        job.setReducerClass(
                TemporalReducer.class);

        job.setMapOutputKeyClass(Text.class);

        job.setMapOutputValueClass(
                AirStatsWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(
                getConf().getInt(
                        "mapreduce.job.reduces", 1));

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
                        new AirQualityTemporalJob(),
                        args));
    }
}

