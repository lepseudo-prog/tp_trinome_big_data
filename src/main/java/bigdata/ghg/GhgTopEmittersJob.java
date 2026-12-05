package bigdata.ghg;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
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
 * Job MapReduce #3 (Etudiant 3) : identification des principaux pays emetteurs (cumul historique,
 * annuel recent, emissions par habitant) et evolution mondiale des gaz (CO2, CH4, N2O, total GES).
 *
 * <p>Chaine en 2 phases MapReduce :
 * <ol>
 *   <li><b>Phase 1 ({@code <output>/details})</b> : agregation par pays (cumul CO2/GES + metriques
 *       de l'annee recente de reference, 2024 par defaut) et par annee (somme mondiale CO2, CH4,
 *       N2O, total GES), avec Combiner associatif activable pour les benchmarks.</li>
 *   <li><b>Phase 2 ({@code <output>/rankings})</b> : calcul distribue des classements Top-N
 *       ({@code TOP_CUMULATIVE_CO2}, {@code TOP_RECENT_CO2}, {@code TOP_RECENT_GHG},
 *       {@code TOP_PER_CAPITA_CO2}) tries par ordre decroissant.</li>
 * </ol>
 *
 * <p>Usage :
 * <pre>
 * hadoop jar tp-bigdata.jar bigdata.ghg.GhgTopEmittersJob \
 *     [-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] \
 *     [-D ghg.recent.year=2024] [-D ghg.top.n=15] \
 *     <owid_clean_dir> <output_dir>
 * </pre>
 */
public class GhgTopEmittersJob extends Configured implements Tool {

  /** Compteurs Hadoop du job Top Emetteurs et evolution des gaz. */
  public enum EmitterCounters {
    INPUT_ROWS,
    SKIPPED_ROWS,
    COUNTRY_SUMMARIES_WRITTEN,
    GAS_TREND_YEARS_WRITTEN,
    RANKING_ROWS_WRITTEN
  }

  /**
   * Phase 1 Mapper : emet pour chaque observation de {@code owid_clean/} :
   * <ul>
   *   <li>{@code C\t<iso>\t<country>} -> vecteur partiel pays (cumul + annee recente) ;</li>
   *   <li>{@code G\t<year>} -> vecteur partiel mondial des gaz (CO2, CH4, N2O, total GES).</li>
   * </ul>
   */
  public static class AggregateMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cle = new Text();
    private final Text valeur = new Text();
    private int anneeRecente;

    @Override
    protected void setup(Context contexte) {
      anneeRecente = contexte.getConfiguration().getInt("ghg.recent.year", 2024);
    }

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String texte = ligne.toString();
      if (texte.trim().isEmpty()) {
        return;
      }
      contexte.getCounter(EmitterCounters.INPUT_ROWS).increment(1);

      String[] champs = texte.split("\t", -1);
      if (champs.length < 15) {
        contexte.getCounter(EmitterCounters.SKIPPED_ROWS).increment(1);
        return;
      }

      String isoCode = champs[0].trim();
      String pays = champs[1].trim();
      int annee;
      try {
        annee = Integer.parseInt(champs[2].trim());
      } catch (NumberFormatException e) {
        contexte.getCounter(EmitterCounters.SKIPPED_ROWS).increment(1);
        return;
      }

      double co2 = lireDoubleOuZero(champs[3]);
      double co2Pc = lireDoubleOuZero(champs[4]);
      double totalGhg = lireDoubleOuZero(champs[5]);
      double ch4 = lireDoubleOuZero(champs[6]);
      double n2o = lireDoubleOuZero(champs[7]);

      boolean estRecent = (annee == anneeRecente);
      double recCo2 = estRecent ? co2 : 0.0;
      double recGhg = estRecent ? totalGhg : 0.0;
      double recPc = estRecent ? co2Pc : 0.0;
      double recCh4 = estRecent ? ch4 : 0.0;
      double recN2o = estRecent ? n2o : 0.0;
      long aCo2 = champs[3].trim().isEmpty() ? 0L : 1L;

      // Vecteur pays : cumCo2, cumGhg, recCo2, recGhg, recPc, recCh4, recN2o, minYear, maxYear, count
      cle.set("C\t" + isoCode + "\t" + pays);
      valeur.set(String.format(Locale.ROOT,
          "%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%d\t%d\t%d",
          co2, totalGhg, recCo2, recGhg, recPc, recCh4, recN2o, annee, annee, aCo2));
      contexte.write(cle, valeur);

      // Vecteur mondial gaz : co2, ch4, n2o, totalGhg, countriesReporting
      if (!champs[3].trim().isEmpty() || !champs[5].trim().isEmpty()
          || !champs[6].trim().isEmpty() || !champs[7].trim().isEmpty()) {
        cle.set("G\t" + annee);
        valeur.set(String.format(Locale.ROOT,
            "%.6f\t%.6f\t%.6f\t%.6f\t1",
            co2, ch4, n2o, totalGhg));
        contexte.write(cle, valeur);
      }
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

  /** Phase 1 Combiner : agrege les vecteurs pays et gaz avant le shuffle. */
  public static class AggregateCombiner extends Reducer<Text, Text, Text, Text> {

    private final Text resultat = new Text();

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String k = cle.toString();
      if (k.startsWith("C\t")) {
        double cumCo2 = 0.0;
        double cumGhg = 0.0;
        double recCo2 = 0.0;
        double recGhg = 0.0;
        double recPc = 0.0;
        double recCh4 = 0.0;
        double recN2o = 0.0;
        int minAnnee = Integer.MAX_VALUE;
        int maxAnnee = Integer.MIN_VALUE;
        long nbAnnees = 0L;

        for (Text v : valeurs) {
          String[] p = v.toString().split("\t", -1);
          if (p.length < 10) {
            continue;
          }
          cumCo2 += Double.parseDouble(p[0]);
          cumGhg += Double.parseDouble(p[1]);
          recCo2 += Double.parseDouble(p[2]);
          recGhg += Double.parseDouble(p[3]);
          recPc += Double.parseDouble(p[4]);
          recCh4 += Double.parseDouble(p[5]);
          recN2o += Double.parseDouble(p[6]);
          minAnnee = Math.min(minAnnee, Integer.parseInt(p[7]));
          maxAnnee = Math.max(maxAnnee, Integer.parseInt(p[8]));
          nbAnnees += Long.parseLong(p[9]);
        }
        resultat.set(String.format(Locale.ROOT,
            "%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%.6f\t%d\t%d\t%d",
            cumCo2, cumGhg, recCo2, recGhg, recPc, recCh4, recN2o, minAnnee, maxAnnee, nbAnnees));
        contexte.write(cle, resultat);
      } else if (k.startsWith("G\t")) {
        double co2 = 0.0;
        double ch4 = 0.0;
        double n2o = 0.0;
        double totalGhg = 0.0;
        long nbPays = 0L;

        for (Text v : valeurs) {
          String[] p = v.toString().split("\t", -1);
          if (p.length < 5) {
            continue;
          }
          co2 += Double.parseDouble(p[0]);
          ch4 += Double.parseDouble(p[1]);
          n2o += Double.parseDouble(p[2]);
          totalGhg += Double.parseDouble(p[3]);
          nbPays += Long.parseLong(p[4]);
        }
        resultat.set(String.format(Locale.ROOT,
            "%.6f\t%.6f\t%.6f\t%.6f\t%d",
            co2, ch4, n2o, totalGhg, nbPays));
        contexte.write(cle, resultat);
      }
    }
  }

  /**
   * Phase 1 Reducer : ecrit deux types de lignes TSV dans {@code <output>/details} :
   * <ul>
   *   <li>{@code COUNTRY_SUMMARY\tiso\tcountry\tregion\tcum_co2\tcum_ghg\trecent_year\trecent_co2\t
   *       recent_ghg\trecent_co2_pc\trecent_ch4\trecent_n2o\tfirst_year\tlast_year\tyears_with_co2}</li>
   *   <li>{@code GAS_TREND_YEAR\tWorld\tyear\tco2\tch4\tn2o\ttotal_ghg\tcountries_reporting}</li>
   * </ul>
   */
  public static class AggregateReducer extends Reducer<Text, Text, NullWritable, Text> {

    private final Text sortie = new Text();
    private int anneeRecente;

    @Override
    protected void setup(Context contexte) {
      anneeRecente = contexte.getConfiguration().getInt("ghg.recent.year", 2024);
    }

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String k = cle.toString();
      if (k.startsWith("C\t")) {
        String[] kp = k.split("\t", -1);
        String iso = kp[1];
        String pays = kp[2];
        String region = RegionMapper.regionPourIso(iso);

        double cumCo2 = 0.0;
        double cumGhg = 0.0;
        double recCo2 = 0.0;
        double recGhg = 0.0;
        double recPc = 0.0;
        double recCh4 = 0.0;
        double recN2o = 0.0;
        int minAnnee = Integer.MAX_VALUE;
        int maxAnnee = Integer.MIN_VALUE;
        long nbAnnees = 0L;

        for (Text v : valeurs) {
          String[] p = v.toString().split("\t", -1);
          if (p.length < 10) {
            continue;
          }
          cumCo2 += Double.parseDouble(p[0]);
          cumGhg += Double.parseDouble(p[1]);
          recCo2 += Double.parseDouble(p[2]);
          recGhg += Double.parseDouble(p[3]);
          recPc += Double.parseDouble(p[4]);
          recCh4 += Double.parseDouble(p[5]);
          recN2o += Double.parseDouble(p[6]);
          minAnnee = Math.min(minAnnee, Integer.parseInt(p[7]));
          maxAnnee = Math.max(maxAnnee, Integer.parseInt(p[8]));
          nbAnnees += Long.parseLong(p[9]);
        }

        sortie.set(String.format(Locale.ROOT,
            "COUNTRY_SUMMARY\t%s\t%s\t%s\t%.3f\t%.3f\t%d\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f\t%d\t%d\t%d",
            iso, pays, region, cumCo2, cumGhg, anneeRecente,
            recCo2, recGhg, recPc, recCh4, recN2o, minAnnee, maxAnnee, nbAnnees));
        contexte.write(NullWritable.get(), sortie);
        contexte.getCounter(EmitterCounters.COUNTRY_SUMMARIES_WRITTEN).increment(1);
      } else if (k.startsWith("G\t")) {
        String annee = k.substring(2);
        double co2 = 0.0;
        double ch4 = 0.0;
        double n2o = 0.0;
        double totalGhg = 0.0;
        long nbPays = 0L;

        for (Text v : valeurs) {
          String[] p = v.toString().split("\t", -1);
          if (p.length < 5) {
            continue;
          }
          co2 += Double.parseDouble(p[0]);
          ch4 += Double.parseDouble(p[1]);
          n2o += Double.parseDouble(p[2]);
          totalGhg += Double.parseDouble(p[3]);
          nbPays += Long.parseLong(p[4]);
        }

        sortie.set(String.format(Locale.ROOT,
            "GAS_TREND_YEAR\tWorld\t%s\t%.3f\t%.3f\t%.3f\t%.3f\t%d",
            annee, co2, ch4, n2o, totalGhg, nbPays));
        contexte.write(NullWritable.get(), sortie);
        contexte.getCounter(EmitterCounters.GAS_TREND_YEARS_WRITTEN).increment(1);
      }
    }
  }

  /**
   * Phase 2 Mapper : lit les lignes {@code COUNTRY_SUMMARY} de la phase 1 et emet vers les
   * 4 classements Top-N ({@code TOP_CUMULATIVE_CO2}, {@code TOP_RECENT_CO2}, {@code TOP_RECENT_GHG},
   * {@code TOP_PER_CAPITA_CO2}).
   */
  public static class TopNMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cle = new Text();
    private final Text valeur = new Text();

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String[] p = ligne.toString().split("\t", -1);
      if (p.length < 15 || !"COUNTRY_SUMMARY".equals(p[0])) {
        return;
      }
      String iso = p[1];
      String pays = p[2];
      String region = p[3];
      double cumCo2 = Double.parseDouble(p[4]);
      String anneeRecente = p[6];
      double recCo2 = Double.parseDouble(p[7]);
      double recGhg = Double.parseDouble(p[8]);
      double recPc = Double.parseDouble(p[9]);

      if (cumCo2 > 0.0) {
        cle.set("TOP_CUMULATIVE_CO2");
        valeur.set(String.format(Locale.ROOT, "%.3f\t%s\t%s\t%s\t%s",
            cumCo2, iso, pays, region, anneeRecente));
        contexte.write(cle, valeur);
      }
      if (recCo2 > 0.0) {
        cle.set("TOP_RECENT_CO2");
        valeur.set(String.format(Locale.ROOT, "%.3f\t%s\t%s\t%s\t%s",
            recCo2, iso, pays, region, anneeRecente));
        contexte.write(cle, valeur);
      }
      if (recGhg > 0.0) {
        cle.set("TOP_RECENT_GHG");
        valeur.set(String.format(Locale.ROOT, "%.3f\t%s\t%s\t%s\t%s",
            recGhg, iso, pays, region, anneeRecente));
        contexte.write(cle, valeur);
      }
      if (recPc > 0.0) {
        cle.set("TOP_PER_CAPITA_CO2");
        valeur.set(String.format(Locale.ROOT, "%.3f\t%s\t%s\t%s\t%s",
            recPc, iso, pays, region, anneeRecente));
        contexte.write(cle, valeur);
      }
    }
  }

  /**
   * Phase 2 Reducer : trie les candidats par metrique decroissante et conserve le Top-N.
   * Format de sortie : {@code category\trank\tiso_code\tcountry\tregion\treference_year\tvalue}.
   */
  public static class TopNReducer extends Reducer<Text, Text, NullWritable, Text> {

    private static final class EntreeClassement {
      final double valeur;
      final String iso;
      final String pays;
      final String region;
      final String annee;

      EntreeClassement(double valeur, String iso, String pays, String region, String annee) {
        this.valeur = valeur;
        this.iso = iso;
        this.pays = pays;
        this.region = region;
        this.annee = annee;
      }
    }

    private final Text sortie = new Text();
    private int topN;

    @Override
    protected void setup(Context contexte) {
      topN = contexte.getConfiguration().getInt("ghg.top.n", 15);
    }

    @Override
    protected void reduce(Text categorie, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      List<EntreeClassement> candidats = new ArrayList<>();
      for (Text v : valeurs) {
        String[] p = v.toString().split("\t", -1);
        if (p.length < 5) {
          continue;
        }
        candidats.add(new EntreeClassement(
            Double.parseDouble(p[0]), p[1], p[2], p[3], p[4]));
      }

      Collections.sort(candidats, new Comparator<EntreeClassement>() {
        @Override
        public int compare(EntreeClassement a, EntreeClassement b) {
          int cmp = Double.compare(b.valeur, a.valeur);
          if (cmp != 0) {
            return cmp;
          }
          return a.iso.compareTo(b.iso);
        }
      });

      int limite = Math.min(topN, candidats.size());
      for (int i = 0; i < limite; i++) {
        EntreeClassement e = candidats.get(i);
        sortie.set(String.format(Locale.ROOT,
            "%s\t%d\t%s\t%s\t%s\t%s\t%.3f",
            categorie.toString(), i + 1, e.iso, e.pays, e.region, e.annee, e.valeur));
        contexte.write(NullWritable.get(), sortie);
        contexte.getCounter(EmitterCounters.RANKING_ROWS_WRITTEN).increment(1);
      }
    }
  }

  @Override
  public int run(String[] arguments) throws Exception {
    Configuration conf = getConf();
    String[] args = new GenericOptionsParser(conf, arguments).getRemainingArgs();
    if (args.length != 2) {
      System.err.println("Usage : hadoop jar tp-bigdata.jar bigdata.ghg.GhgTopEmittersJob "
          + "[-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] "
          + "[-D ghg.recent.year=2024] [-D ghg.top.n=15] <owid_clean_dir> <output_dir>");
      ToolRunner.printGenericCommandUsage(System.err);
      return 2;
    }

    String baseSortie = args[1].endsWith("/") ? args[1].substring(0, args[1].length() - 1) : args[1];
    String dirDetails = baseSortie + "/details";
    String dirRankings = baseSortie + "/rankings";

    // Phase 1 : agregation pays + evolution mondiale des gaz
    Job job1 = Job.getInstance(conf, "GhgTopEmittersJob-Aggregate");
    job1.setJarByClass(GhgTopEmittersJob.class);
    job1.setInputFormatClass(TextInputFormat.class);
    job1.setMapperClass(AggregateMapper.class);
    if (conf.getBoolean("ghg.combiner.enabled", true)) {
      job1.setCombinerClass(AggregateCombiner.class);
    }
    job1.setReducerClass(AggregateReducer.class);
    job1.setMapOutputKeyClass(Text.class);
    job1.setMapOutputValueClass(Text.class);
    job1.setOutputKeyClass(NullWritable.class);
    job1.setOutputValueClass(Text.class);

    FileInputFormat.addInputPaths(job1, args[0]);
    FileOutputFormat.setOutputPath(job1, new Path(dirDetails));
    if (!job1.waitForCompletion(true)) {
      return 1;
    }

    // Phase 2 : classements Top-N tries (1 reducer pour ordre global par categorie)
    Configuration conf2 = new Configuration(conf);
    Job job2 = Job.getInstance(conf2, "GhgTopEmittersJob-TopN");
    job2.setJarByClass(GhgTopEmittersJob.class);
    job2.setInputFormatClass(TextInputFormat.class);
    job2.setMapperClass(TopNMapper.class);
    job2.setReducerClass(TopNReducer.class);
    job2.setNumReduceTasks(1);
    job2.setMapOutputKeyClass(Text.class);
    job2.setMapOutputValueClass(Text.class);
    job2.setOutputKeyClass(NullWritable.class);
    job2.setOutputValueClass(Text.class);

    FileInputFormat.addInputPath(job2, new Path(dirDetails));
    FileOutputFormat.setOutputPath(job2, new Path(dirRankings));
    return job2.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] arguments) throws Exception {
    System.exit(ToolRunner.run(new GhgTopEmittersJob(), arguments));
  }
}
