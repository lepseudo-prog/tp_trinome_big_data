package bigdata.ghg;

import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job MapReduce #2 (Etudiant 3) : agregation mondiale et regionale des emissions de CO2 par source
 * ({@code coal}, {@code oil}, {@code gas}, {@code cement}, {@code flaring}, {@code land_use_change})
 * par annee et par decennie.
 *
 * <p>Entree : {@code owid_clean/} (TSV 15 colonnes conforme au contrat du depot).
 *
 * <p>Sortie TSV (sans en-tete) :
 * {@code granularity\tregion\tperiod\tcoal\toil\tgas\tcement\tflaring\tluc\tfossil_sum\t
 * total_with_luc\tco2_reported\tdominant_source\tcountry_records}
 * ou {@code granularity} vaut {@code WORLD_YEAR}, {@code WORLD_DECADE}, {@code REGION_YEAR} ou
 * {@code REGION_DECADE}.
 *
 * <p>Usage :
 * <pre>
 * hadoop jar tp-bigdata.jar bigdata.ghg.GhgBySourceJob \
 *     [-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] \
 *     [-D ghg.source.min.year=1850] \
 *     <owid_clean_dir> <output_dir>
 * </pre>
 */
public class GhgBySourceJob extends Configured implements Tool {

  /** Compteurs Hadoop du job d'agregation par source. */
  public enum SourceCounters {
    INPUT_ROWS,
    SKIPPED_ROWS,
    SKIPPED_BEFORE_MIN_YEAR,
    MAP_RECORDS_EMITTED,
    OUTPUT_ROWS
  }

  /**
   * Mapper : lit chaque ligne de {@code owid_clean/}, associe le code ISO-3 a sa region
   * geographique via {@link RegionMapper}, et emet 4 cles d'agregation (monde/region x annee/decennie).
   */
  public static class SourceMapper extends Mapper<LongWritable, Text, Text, SourceStatsWritable> {

    private final Text cle = new Text();
    private final SourceStatsWritable stats = new SourceStatsWritable();
    private int anneeMin;

    @Override
    protected void setup(Context contexte) {
      anneeMin = contexte.getConfiguration().getInt("ghg.source.min.year", 1850);
    }

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String texte = ligne.toString();
      if (texte.trim().isEmpty()) {
        return;
      }
      contexte.getCounter(SourceCounters.INPUT_ROWS).increment(1);

      String[] champs = texte.split("\t", -1);
      if (champs.length < 15) {
        contexte.getCounter(SourceCounters.SKIPPED_ROWS).increment(1);
        return;
      }

      String isoCode = champs[0].trim();
      String anneeTexte = champs[2].trim();
      int annee;
      try {
        annee = Integer.parseInt(anneeTexte);
      } catch (NumberFormatException e) {
        contexte.getCounter(SourceCounters.SKIPPED_ROWS).increment(1);
        return;
      }
      if (annee < anneeMin) {
        contexte.getCounter(SourceCounters.SKIPPED_BEFORE_MIN_YEAR).increment(1);
        return;
      }

      double co2 = lireDoubleOuZero(champs[3]);
      double coal = lireDoubleOuZero(champs[8]);
      double oil = lireDoubleOuZero(champs[9]);
      double gas = lireDoubleOuZero(champs[10]);
      double cement = lireDoubleOuZero(champs[11]);
      double flaring = lireDoubleOuZero(champs[12]);
      double luc = lireDoubleOuZero(champs[13]);

      // Ignorer les lignes sans aucune emission renseignee
      if (co2 == 0.0 && coal == 0.0 && oil == 0.0 && gas == 0.0
          && cement == 0.0 && flaring == 0.0 && luc == 0.0) {
        return;
      }

      String region = RegionMapper.regionPourIso(isoCode);
      String decennie = ((annee / 10) * 10) + "s";

      stats.set(coal, oil, gas, cement, flaring, luc, co2, 1L);

      // 1. Monde par annee
      cle.set("WORLD_YEAR\tWorld\t" + anneeTexte);
      contexte.write(cle, stats);

      // 2. Monde par decennie
      cle.set("WORLD_DECADE\tWorld\t" + decennie);
      contexte.write(cle, stats);

      // 3. Region par annee
      cle.set("REGION_YEAR\t" + region + "\t" + anneeTexte);
      contexte.write(cle, stats);

      // 4. Region par decennie
      cle.set("REGION_DECADE\t" + region + "\t" + decennie);
      contexte.write(cle, stats);

      contexte.getCounter(SourceCounters.MAP_RECORDS_EMITTED).increment(4);
    }

    private static double lireDoubleOuZero(String champ) {
      String s = champ.trim();
      if (s.isEmpty()) {
        return 0.0;
      }
      try {
        double v = Double.parseDouble(s);
        return Double.isFinite(v) ? v : 0.0;
      } catch (NumberFormatException e) {
        return 0.0;
      }
    }
  }

  /** Combiner associatif : somme les vecteurs d'emissions par cle localement avant le shuffle. */
  public static class SourceCombiner
      extends Reducer<Text, SourceStatsWritable, Text, SourceStatsWritable> {

    private final SourceStatsWritable somme = new SourceStatsWritable();

    @Override
    protected void reduce(Text cle, Iterable<SourceStatsWritable> valeurs, Context contexte)
        throws IOException, InterruptedException {
      somme.reset();
      for (SourceStatsWritable v : valeurs) {
        somme.add(v);
      }
      contexte.write(cle, somme);
    }
  }

  /** Reducer final : somme definitive et identification de la source dominante. */
  public static class SourceReducer
      extends Reducer<Text, SourceStatsWritable, NullWritable, Text> {

    private final SourceStatsWritable somme = new SourceStatsWritable();
    private final Text sortie = new Text();

    @Override
    protected void reduce(Text cle, Iterable<SourceStatsWritable> valeurs, Context contexte)
        throws IOException, InterruptedException {
      somme.reset();
      for (SourceStatsWritable v : valeurs) {
        somme.add(v);
      }
      String ligneTsv = String.format(Locale.ROOT,
          "%s\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%s\t%d",
          cle.toString(),
          somme.getCoal(),
          somme.getOil(),
          somme.getGas(),
          somme.getCement(),
          somme.getFlaring(),
          somme.getLuc(),
          somme.getFossilSum(),
          somme.getTotalWithLuc(),
          somme.getCo2Reported(),
          somme.getDominantSource(),
          somme.getCount());
      sortie.set(ligneTsv);
      contexte.write(NullWritable.get(), sortie);
      contexte.getCounter(SourceCounters.OUTPUT_ROWS).increment(1);
    }
  }

  @Override
  public int run(String[] arguments) throws Exception {
    Configuration conf = getConf();
    String[] args = new GenericOptionsParser(conf, arguments).getRemainingArgs();
    if (args.length != 2) {
      System.err.println("Usage : hadoop jar tp-bigdata.jar bigdata.ghg.GhgBySourceJob "
          + "[-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] "
          + "[-D ghg.source.min.year=1850] <owid_clean_dir> <output_dir>");
      ToolRunner.printGenericCommandUsage(System.err);
      return 2;
    }

    Job job = Job.getInstance(conf, "GhgBySourceJob");
    job.setJarByClass(GhgBySourceJob.class);
    job.setInputFormatClass(TextInputFormat.class);

    job.setMapperClass(SourceMapper.class);
    if (conf.getBoolean("ghg.combiner.enabled", true)) {
      job.setCombinerClass(SourceCombiner.class);
    }
    job.setReducerClass(SourceReducer.class);

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(SourceStatsWritable.class);
    job.setOutputKeyClass(NullWritable.class);
    job.setOutputValueClass(Text.class);

    FileInputFormat.addInputPaths(job, args[0]);
    FileOutputFormat.setOutputPath(job, new Path(args[1]));

    return job.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] arguments) throws Exception {
    System.exit(ToolRunner.run(new GhgBySourceJob(), arguments));
  }
}
