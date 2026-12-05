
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

public class AirQualityDailyJob
        extends Configured implements Tool {


    public enum Counters {
        TOTAL_ROWS,
        VALID_ROWS,
        INVALID_ROWS,
        AQI_ABOVE_100,
        AQI_ABOVE_150
    }


    public static class AirMapper extends Mapper<
            LongWritable, Text,
            Text, AirStatsWritable> {

        @Override
        public void map(
                LongWritable key,
                Text value,
                Context context)
                throws IOException, InterruptedException {

            context.getCounter(Counters.TOTAL_ROWS)
                    .increment(1);

            String[] t = value.toString().split("\t", -1);

            if (t.length != 9) {
                context.getCounter(Counters.INVALID_ROWS)
                        .increment(1);
                return;
            }

            try {

                LocalDate date = LocalDate.parse(t[0]);

                String pollutant = t[1];
            if ("ozone".equalsIgnoreCase(pollutant)) {
                pollutant = "Ozone";
            } else if ("pm25".equalsIgnoreCase(pollutant)
                    || "pm2.5".equalsIgnoreCase(pollutant)) {
                pollutant = "PM2.5";
            } else if ("no2".equalsIgnoreCase(pollutant)) {
                pollutant = "NO2";
            } else if ("co".equalsIgnoreCase(pollutant)) {
                pollutant = "CO";
            }

                String state = t[2];
                String county = t[3];

                double lat = Double.parseDouble(t[4]);
                double lon = Double.parseDouble(t[5]);
                double mean = Double.parseDouble(t[6]);
                double max = Double.parseDouble(t[7]);
                int aqi = Integer.parseInt(t[8]);

                int year = date.getYear();

                // Validation des donnees

                if (state.isEmpty()
                        || county.isEmpty()
                        || pollutant.isEmpty()
                        || !Double.isFinite(lat)
                        || !Double.isFinite(lon)
                        || !Double.isFinite(mean)
                        || !Double.isFinite(max)
                        || lat < -90 || lat > 90
                        || lon < -180 || lon > 180
                        || mean < 0 || max < 0
                        || aqi < 0) {

                    context.getCounter(Counters.INVALID_ROWS)
                            .increment(1);
                    return;
                }

                // Construction de la cle composite

                String zoneKey =
                        state + "\t"
                                + county + "\t"
                                + pollutant + "\t"
                                + date.toString();

                AirStatsWritable stats =
                        new AirStatsWritable(
                                mean, max, aqi, lat, lon);

                context.write(new Text(zoneKey), stats);

                context.getCounter(Counters.VALID_ROWS)
                        .increment(1);

                if (aqi > 100) {
                    context.getCounter(Counters.AQI_ABOVE_100)
                            .increment(1);
                }

                if (aqi > 150) {
                    context.getCounter(Counters.AQI_ABOVE_150)
                            .increment(1);
                }

            } catch (IllegalArgumentException
                     | java.time.DateTimeException e) {

                context.getCounter(Counters.INVALID_ROWS)
                        .increment(1);
            }
        }
    }


    public static class AirCombiner extends Reducer<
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


    public static class AirReducer extends Reducer<
            Text, AirStatsWritable,
            Text, Text> {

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

            // Construction du resultat TSV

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

    @Override
    public int run(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println(
                    "Usage: AirQualityDailyJob "
                            + "<input> <output>");
            return 1;
        }

        Job job = Job.getInstance(
                getConf(),
                "Air Quality Daily");

        job.setJarByClass(AirQualityDailyJob.class);

        job.setMapperClass(AirMapper.class);

        // Combiner activable ou desactivable
        // pour les benchmarks

        if (getConf().getBoolean(
                "air.combiner.enabled", true)) {

            job.setCombinerClass(AirCombiner.class);
        }

        job.setReducerClass(AirReducer.class);

        // Types intermediaires

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(
                AirStatsWritable.class);

        // Types finaux

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Nombre de reducers configurable

        job.setNumReduceTasks(
                getConf().getInt(
                        "mapreduce.job.reduces", 1));

        // Entree et sortie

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
                        new AirQualityDailyJob(),
                        args));
    }
}
