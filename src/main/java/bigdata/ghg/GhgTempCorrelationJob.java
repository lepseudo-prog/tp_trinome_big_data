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
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job MapReduce #4 (Etudiant 3) : jointure Reduce-Side ({@link MultipleInputs}) sur
 * {@code (country, year)} entre les emissions de GES ({@code owid_clean/}) et les anomalies de
 * temperature ({@code fao_clean/}), suivie du calcul des correlations de Pearson et tendances
 * de rechauffement.
 *
 * <p>Chaine en 2 phases MapReduce :
 * <ol>
 *   <li><b>Phase 1 ({@code <output>/joined})</b> : jointure Reduce-Side entre {@code owid_clean/}
 *       et {@code fao_clean/} au niveau pays ET au niveau mondial ({@code WORLD}). Un Combiner
 *       optionnel pre-agrege les 12 mois FAOSTAT par (pays, annee) et les ~220 pays OWID pour la
 *       cle mondiale avant le shuffle.</li>
 *   <li><b>Phase 2 ({@code <output>/correlations})</b> : calcul de la correlation de Pearson
 *       ({@code r} et {@code R2}) entre emissions (CO2 annuel, CO2 cumule, total GES annuel) et
 *       anomalie de temperature FAOSTAT, pente de rechauffement et ecart thermique entre periode
 *       de reference (1961-1990) et periode recente (2015-2024).</li>
 * </ol>
 *
 * <p>Usage :
 * <pre>
 * hadoop jar tp-bigdata.jar bigdata.ghg.GhgTempCorrelationJob \
 *     [-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] \
 *     [-D ghg.corr.min.years=20] \
 *     <owid_clean_dir> <fao_clean_dir> <output_dir>
 * </pre>
 */
public class GhgTempCorrelationJob extends Configured implements Tool {

  /** Compteurs Hadoop pour la jointure et le calcul de correlation. */
  public enum CorrelationCounters {
    OWID_INPUT_ROWS,
    FAO_INPUT_ROWS,
    JOINED_COUNTRY_YEARS,
    JOINED_WORLD_YEARS,
    UNMATCHED_OWID,
    UNMATCHED_FAO,
    CORRELATIONS_COMPUTED,
    CORRELATIONS_INSUFFICIENT_YEARS
  }

  /** Mapper OWID : emet les observations par pays et contribue a l'agregat annuel mondial. */
  public static class OwidJoinMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cle = new Text();
    private final Text valeur = new Text();

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String texte = ligne.toString();
      if (texte.trim().isEmpty()) {
        return;
      }
      String[] c = texte.split("\t", -1);
      if (c.length < 15) {
        return;
      }
      contexte.getCounter(CorrelationCounters.OWID_INPUT_ROWS).increment(1);

      String iso = c[0].trim();
      String pays = c[1].trim();
      String annee = c[2].trim();
      String co2 = c[3].trim();
      String totalGhg = c[5].trim();
      String tempFromGhg = c[14].trim();

      // Entree pays pour jointure (country, year)
      cle.set("C\t" + pays + "\t" + annee);
      valeur.set("O\t" + iso + "\t" + co2 + "\t" + totalGhg + "\t" + tempFromGhg);
      contexte.write(cle, valeur);

      // Contribution a la serie mondiale annuelle
      double co2Num = lireDoubleOuZero(co2);
      double ghgNum = lireDoubleOuZero(totalGhg);
      double tempGhgNum = lireDoubleOuZero(tempFromGhg);
      int aGhg = totalGhg.isEmpty() ? 0 : 1;
      cle.set("W\tWorld\t" + annee);
      valeur.set(String.format(Locale.ROOT,
          "OW\t%.6f\t%.6f\t%.6f\t%d\t1",
          co2Num, ghgNum, tempGhgNum, aGhg));
      contexte.write(cle, valeur);
    }

    private static double lireDoubleOuZero(String s) {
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

  /** Mapper FAOSTAT : emet les anomalies mensuelles pour chaque (country, year) et pour World. */
  public static class FaoJoinMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cle = new Text();
    private final Text valeur = new Text();

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String texte = ligne.toString();
      if (texte.trim().isEmpty()) {
        return;
      }
      String[] c = texte.split("\t", -1);
      if (c.length < 4) {
        return;
      }
      contexte.getCounter(CorrelationCounters.FAO_INPUT_ROWS).increment(1);

      String pays = c[0].trim();
      String annee = c[1].trim();
      String tempTexte = c[3].trim();
      double temp;
      try {
        temp = Double.parseDouble(tempTexte);
      } catch (NumberFormatException e) {
        return;
      }

      if ("World".equals(pays)) {
        cle.set("W\tWorld\t" + annee);
        valeur.set(String.format(Locale.ROOT, "FW\t%.6f\t1", temp));
      } else {
        cle.set("C\t" + pays + "\t" + annee);
        valeur.set(String.format(Locale.ROOT, "F\t%.6f\t1", temp));
      }
      contexte.write(cle, valeur);
    }
  }

  /**
   * Combiner de jointure : pre-agrege les 12 releves mensuels FAOSTAT par (pays, annee) ainsi que
   * les contributions mondiales OWID/FAOSTAT avant le shuffle.
   */
  public static class JoinCombiner extends Reducer<Text, Text, Text, Text> {

    private final Text sortie = new Text();

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      double faoSum = 0.0;
      long faoCount = 0L;
      double owCo2 = 0.0;
      double owGhg = 0.0;
      double owTempGhg = 0.0;
      long owGhgCount = 0L;
      long owCount = 0L;
      double fwSum = 0.0;
      long fwCount = 0L;

      for (Text v : valeurs) {
        String s = v.toString();
        if (s.startsWith("O\t")) {
          contexte.write(cle, v);
        } else if (s.startsWith("F\t")) {
          String[] p = s.split("\t", -1);
          faoSum += Double.parseDouble(p[1]);
          faoCount += Long.parseLong(p[2]);
        } else if (s.startsWith("OW\t")) {
          String[] p = s.split("\t", -1);
          owCo2 += Double.parseDouble(p[1]);
          owGhg += Double.parseDouble(p[2]);
          owTempGhg += Double.parseDouble(p[3]);
          owGhgCount += Long.parseLong(p[4]);
          owCount += Long.parseLong(p[5]);
        } else if (s.startsWith("FW\t")) {
          String[] p = s.split("\t", -1);
          fwSum += Double.parseDouble(p[1]);
          fwCount += Long.parseLong(p[2]);
        }
      }

      if (faoCount > 0) {
        sortie.set(String.format(Locale.ROOT, "F\t%.6f\t%d", faoSum, faoCount));
        contexte.write(cle, sortie);
      }
      if (owCount > 0) {
        sortie.set(String.format(Locale.ROOT, "OW\t%.6f\t%.6f\t%.6f\t%d\t%d",
            owCo2, owGhg, owTempGhg, owGhgCount, owCount));
        contexte.write(cle, sortie);
      }
      if (fwCount > 0) {
        sortie.set(String.format(Locale.ROOT, "FW\t%.6f\t%d", fwSum, fwCount));
        contexte.write(cle, sortie);
      }
    }
  }

  /**
   * Reducer de jointure : effectue une jointure interne (inner join) entre OWID et FAOSTAT pour
   * chaque (pays, annee) et pour (World, annee).
   *
   * <p>Format de sortie ({@code <output>/joined}) :
   * {@code scope\tiso_code\tcountry\tyear\tco2\ttotal_ghg\ttemp_from_ghg\tfao_temp_change\tmonths_count}
   */
  public static class JoinReducer extends Reducer<Text, Text, NullWritable, Text> {

    private final Text sortie = new Text();

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String[] kp = cle.toString().split("\t", -1);
      if (kp.length < 3) {
        return;
      }
      String scopeTag = kp[0];
      String pays = kp[1];
      String annee = kp[2];

      if ("C".equals(scopeTag)) {
        String iso = null;
        String co2 = "";
        String ghg = "";
        String tempGhg = "";
        double faoSum = 0.0;
        long faoCount = 0L;

        for (Text v : valeurs) {
          String s = v.toString();
          if (s.startsWith("O\t")) {
            String[] p = s.split("\t", -1);
            iso = p[1];
            co2 = p[2];
            ghg = p[3];
            tempGhg = p[4];
          } else if (s.startsWith("F\t")) {
            String[] p = s.split("\t", -1);
            faoSum += Double.parseDouble(p[1]);
            faoCount += Long.parseLong(p[2]);
          }
        }

        if (iso != null && faoCount > 0) {
          double faoAvg = faoSum / faoCount;
          sortie.set(String.format(Locale.ROOT,
              "COUNTRY\t%s\t%s\t%s\t%s\t%s\t%s\t%.6f\t%d",
              iso, pays, annee, co2, ghg, tempGhg, faoAvg, faoCount));
          contexte.write(NullWritable.get(), sortie);
          contexte.getCounter(CorrelationCounters.JOINED_COUNTRY_YEARS).increment(1);
        } else if (iso != null) {
          contexte.getCounter(CorrelationCounters.UNMATCHED_OWID).increment(1);
        } else if (faoCount > 0) {
          contexte.getCounter(CorrelationCounters.UNMATCHED_FAO).increment(1);
        }
      } else if ("W".equals(scopeTag)) {
        double owCo2 = 0.0;
        double owGhg = 0.0;
        double owTempGhg = 0.0;
        long owGhgCount = 0L;
        long owCount = 0L;
        double fwSum = 0.0;
        long fwCount = 0L;

        for (Text v : valeurs) {
          String s = v.toString();
          if (s.startsWith("OW\t")) {
            String[] p = s.split("\t", -1);
            owCo2 += Double.parseDouble(p[1]);
            owGhg += Double.parseDouble(p[2]);
            owTempGhg += Double.parseDouble(p[3]);
            owGhgCount += Long.parseLong(p[4]);
            owCount += Long.parseLong(p[5]);
          } else if (s.startsWith("FW\t")) {
            String[] p = s.split("\t", -1);
            fwSum += Double.parseDouble(p[1]);
            fwCount += Long.parseLong(p[2]);
          }
        }

        if (owCount > 0 && fwCount > 0) {
          double faoAvg = fwSum / fwCount;
          String ghgStr = owGhgCount > 0 ? String.format(Locale.ROOT, "%.3f", owGhg) : "";
          String tempGhgStr = owGhgCount > 0 ? String.format(Locale.ROOT, "%.6f", owTempGhg) : "";
          sortie.set(String.format(Locale.ROOT,
              "WORLD\tWRL\tWorld\t%s\t%.3f\t%s\t%s\t%.6f\t%d",
              annee, owCo2, ghgStr, tempGhgStr, faoAvg, fwCount));
          contexte.write(NullWritable.get(), sortie);
          contexte.getCounter(CorrelationCounters.JOINED_WORLD_YEARS).increment(1);
        }
      }
    }
  }

  /** Phase 2 Mapper : regroupe les lignes jointes par entite (World ou pays). */
  public static class CorrelationMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cle = new Text();
    private final Text valeur = new Text();

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String[] p = ligne.toString().split("\t", -1);
      if (p.length < 9) {
        return;
      }
      // cle = scope\tiso\tcountry ; valeur = year\tco2\ttotal_ghg\tfao_temp_change
      cle.set(p[0] + "\t" + p[1] + "\t" + p[2]);
      valeur.set(p[3] + "\t" + p[4] + "\t" + p[5] + "\t" + p[7]);
      contexte.write(cle, valeur);
    }
  }

  /**
   * Phase 2 Reducer : calcule les coefficients de correlation de Pearson ({@code r}, {@code R2})
   * et la tendance de rechauffement pour World et pour chaque pays disposant d'au moins
   * {@code ghg.corr.min.years} annees jointes.
   *
   * <p>Format de sortie ({@code <output>/correlations}) :
   * {@code scope\tiso_code\tcountry\tn_years\tyear_min\tyear_max\tr_annual_co2\tr2_annual_co2\t
   * r_cumul_co2\tr2_cumul_co2\tr_annual_ghg\tslope_deg_per_gt_cumul\tmean_temp_1961_1990\t
   * mean_temp_2015_2024\tdelta_temp}
   */
  public static class CorrelationReducer extends Reducer<Text, Text, NullWritable, Text> {

    private static final class Observation {
      final int annee;
      final double co2;
      final boolean aCo2;
      final double ghg;
      final boolean aGhg;
      final double temp;

      Observation(int annee, double co2, boolean aCo2, double ghg, boolean aGhg, double temp) {
        this.annee = annee;
        this.co2 = co2;
        this.aCo2 = aCo2;
        this.ghg = ghg;
        this.aGhg = aGhg;
        this.temp = temp;
      }
    }

    private final Text sortie = new Text();
    private int minAnnees;

    @Override
    protected void setup(Context contexte) {
      minAnnees = contexte.getConfiguration().getInt("ghg.corr.min.years", 20);
    }

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      List<Observation> obs = new ArrayList<>();
      for (Text v : valeurs) {
        String[] p = v.toString().split("\t", -1);
        if (p.length < 4) {
          continue;
        }
        int annee = Integer.parseInt(p[0]);
        boolean aCo2 = !p[1].isEmpty();
        double co2 = aCo2 ? Double.parseDouble(p[1]) : 0.0;
        boolean aGhg = !p[2].isEmpty();
        double ghg = aGhg ? Double.parseDouble(p[2]) : 0.0;
        double temp = Double.parseDouble(p[3]);
        obs.add(new Observation(annee, co2, aCo2, ghg, aGhg, temp));
      }

      if (obs.size() < minAnnees) {
        contexte.getCounter(CorrelationCounters.CORRELATIONS_INSUFFICIENT_YEARS).increment(1);
        return;
      }

      Collections.sort(obs, new Comparator<Observation>() {
        @Override
        public int compare(Observation a, Observation b) {
          return Integer.compare(a.annee, b.annee);
        }
      });

      List<Double> xAnnCo2 = new ArrayList<>();
      List<Double> yAnnCo2 = new ArrayList<>();
      List<Double> xCumCo2Gt = new ArrayList<>();
      List<Double> yCumCo2 = new ArrayList<>();
      List<Double> xGhg = new ArrayList<>();
      List<Double> yGhg = new ArrayList<>();

      double cumulMt = 0.0;
      double sumEarly = 0.0;
      int nEarly = 0;
      double sumRecent = 0.0;
      int nRecent = 0;

      for (Observation o : obs) {
        if (o.aCo2) {
          cumulMt += o.co2;
          xAnnCo2.add(o.co2);
          yAnnCo2.add(o.temp);
          xCumCo2Gt.add(cumulMt / 1000.0); // en Gt CO2
          yCumCo2.add(o.temp);
        }
        if (o.aGhg) {
          xGhg.add(o.ghg);
          yGhg.add(o.temp);
        }
        if (o.annee >= 1961 && o.annee <= 1990) {
          sumEarly += o.temp;
          nEarly++;
        } else if (o.annee >= 2015 && o.annee <= 2024) {
          sumRecent += o.temp;
          nRecent++;
        }
      }

      double[] statAnnCo2 = pearsonEtPente(xAnnCo2, yAnnCo2);
      double[] statCumCo2 = pearsonEtPente(xCumCo2Gt, yCumCo2);
      double[] statGhg = pearsonEtPente(xGhg, yGhg);

      double meanEarly = nEarly > 0 ? sumEarly / nEarly : Double.NaN;
      double meanRecent = nRecent > 0 ? sumRecent / nRecent : Double.NaN;
      double delta = (nEarly > 0 && nRecent > 0) ? (meanRecent - meanEarly) : Double.NaN;

      int yearMin = obs.get(0).annee;
      int yearMax = obs.get(obs.size() - 1).annee;

      sortie.set(String.format(Locale.ROOT,
          "%s\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s",
          cle.toString(),
          obs.size(),
          yearMin,
          yearMax,
          formaterDouble(statAnnCo2[0], 4),
          formaterDouble(Double.isNaN(statAnnCo2[0]) ? Double.NaN : statAnnCo2[0] * statAnnCo2[0], 4),
          formaterDouble(statCumCo2[0], 4),
          formaterDouble(Double.isNaN(statCumCo2[0]) ? Double.NaN : statCumCo2[0] * statCumCo2[0], 4),
          formaterDouble(statGhg[0], 4),
          formaterDouble(statCumCo2[1], 6),
          formaterDouble(meanEarly, 4),
          formaterDouble(meanRecent, 4),
          formaterDouble(delta, 4)));
      contexte.write(NullWritable.get(), sortie);
      contexte.getCounter(CorrelationCounters.CORRELATIONS_COMPUTED).increment(1);
    }

    /** Retourne {r_pearson, pente_regression} pour les series x et y. */
    private static double[] pearsonEtPente(List<Double> x, List<Double> y) {
      int n = Math.min(x.size(), y.size());
      if (n < 3) {
        return new double[]{Double.NaN, Double.NaN};
      }
      double sumX = 0.0;
      double sumY = 0.0;
      for (int i = 0; i < n; i++) {
        sumX += x.get(i);
        sumY += y.get(i);
      }
      double meanX = sumX / n;
      double meanY = sumY / n;

      double sxx = 0.0;
      double syy = 0.0;
      double sxy = 0.0;
      for (int i = 0; i < n; i++) {
        double dx = x.get(i) - meanX;
        double dy = y.get(i) - meanY;
        sxx += dx * dx;
        syy += dy * dy;
        sxy += dx * dy;
      }
      if (sxx <= 1e-12 || syy <= 1e-12) {
        return new double[]{Double.NaN, Double.NaN};
      }
      double r = sxy / Math.sqrt(sxx * syy);
      double slope = sxy / sxx;
      return new double[]{r, slope};
    }

    private static String formaterDouble(double val, int decimales) {
      if (Double.isNaN(val) || !Double.isFinite(val)) {
        return "";
      }
      return String.format(Locale.ROOT, "%." + decimales + "f", val);
    }
  }

  @Override
  public int run(String[] arguments) throws Exception {
    Configuration conf = getConf();
    String[] args = new GenericOptionsParser(conf, arguments).getRemainingArgs();
    if (args.length != 3) {
      System.err.println("Usage : hadoop jar tp-bigdata.jar bigdata.ghg.GhgTempCorrelationJob "
          + "[-D mapred.reduce.tasks=N] [-D ghg.combiner.enabled=true|false] "
          + "[-D ghg.corr.min.years=20] <owid_clean_dir> <fao_clean_dir> <output_dir>");
      ToolRunner.printGenericCommandUsage(System.err);
      return 2;
    }

    String baseSortie = args[2].endsWith("/") ? args[2].substring(0, args[2].length() - 1) : args[2];
    String dirJoined = baseSortie + "/joined";
    String dirCorr = baseSortie + "/correlations";

    // Phase 1 : Jointure Reduce-Side MultipleInputs
    Job job1 = Job.getInstance(conf, "GhgTempCorrelationJob-Join");
    job1.setJarByClass(GhgTempCorrelationJob.class);

    MultipleInputs.addInputPath(job1, new Path(args[0]), TextInputFormat.class, OwidJoinMapper.class);
    MultipleInputs.addInputPath(job1, new Path(args[1]), TextInputFormat.class, FaoJoinMapper.class);

    if (conf.getBoolean("ghg.combiner.enabled", true)) {
      job1.setCombinerClass(JoinCombiner.class);
    }
    job1.setReducerClass(JoinReducer.class);
    job1.setMapOutputKeyClass(Text.class);
    job1.setMapOutputValueClass(Text.class);
    job1.setOutputKeyClass(NullWritable.class);
    job1.setOutputValueClass(Text.class);

    FileOutputFormat.setOutputPath(job1, new Path(dirJoined));
    if (!job1.waitForCompletion(true)) {
      return 1;
    }

    // Phase 2 : Calcul des correlations de Pearson et tendances
    Configuration conf2 = new Configuration(conf);
    Job job2 = Job.getInstance(conf2, "GhgTempCorrelationJob-Stats");
    job2.setJarByClass(GhgTempCorrelationJob.class);
    job2.setInputFormatClass(TextInputFormat.class);
    job2.setMapperClass(CorrelationMapper.class);
    job2.setReducerClass(CorrelationReducer.class);
    job2.setNumReduceTasks(1);
    job2.setMapOutputKeyClass(Text.class);
    job2.setMapOutputValueClass(Text.class);
    job2.setOutputKeyClass(NullWritable.class);
    job2.setOutputValueClass(Text.class);

    FileInputFormat.addInputPath(job2, new Path(dirJoined));
    FileOutputFormat.setOutputPath(job2, new Path(dirCorr));
    return job2.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] arguments) throws Exception {
    System.exit(ToolRunner.run(new GhgTempCorrelationJob(), arguments));
  }
}
