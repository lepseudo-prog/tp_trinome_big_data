package bigdata.clean;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job MapReduce #1 (Étudiant 1, J3–J5) : prétraitement des CSV bruts EPA AirData.
 *
 * <p>Entrées : fichiers {@code daily_<code>_<année>.csv} et/ou {@code hourly_<code>_<année>.csv}
 * d'EPA AirData (la nature du fichier est détectée d'après son nom).
 *
 * <p>Traitement :
 * <ul>
 *   <li>parsing CSV tolérant aux champs quotés contenant des virgules (commons-csv) ; les colonnes
 *       sont repérées par leur en-tête relu au début de chaque fichier (robuste aux variations
 *       d'ordre ou de nom entre années), y compris pour les splits qui ne contiennent pas
 *       l'en-tête ;</li>
 *   <li>suppression des observations incomplètes ou invalides : valeurs manquantes, négatives,
 *       aberrantes (AQI hors [0 ; 500], coordonnées hors globe) ;</li>
 *   <li>déduplication <b>distribuée</b> par la clé composite
 *       {@code State Code | County Code | Site Num | POC | Parameter Code | Date Local} :
 *       le reducer conserve une seule observation par clé, choisie de façon déterministe
 *       (AQI renseigné &gt; révision la plus récente &gt; ligne minimale), les autres sont
 *       comptées comme doublons — les fichiers EPA contiennent en effet plusieurs « lignes
 *       par clé » (standards 1-HOUR / 8-HR distincts, révisions successives) ;</li>
 *   <li>sortie au format TSV du contrat du dépôt (sans en-tête, sans guillemets) :
 *       {@code date \t pollutant \t state \t county \t lat \t lon \t mean_val \t max_val \t aqi}.
 *       Fichiers quotidiens : {@code mean_val = Arithmetic Mean}, {@code max_val = 1st Max Value},
 *       {@code aqi = AQI}. Les fichiers horaires sont sautés ({@code SKIPPED_HOURLY_ROWS}) :
 *       ils ne portent ni AQI ni maximum journalier — leur exploitation relèvera d'un job
 *       dédié si les benchmarks de volume le demandent.</li>
 * </ul>
 *
 * <p>Compteurs Hadoop (tableau du rapport) :
 * <ul>
 *   <li>{@code TOTAL_ROWS} : lignes de données candidates (hors en-têtes, lignes vides et fichiers
 *       horaires sautés) ;</li>
 *   <li>{@code VALID_ROWS} : observations conservées et écrites ;</li>
 *   <li>{@code DUPLICATES} : doublons supprimés ;</li>
 *   <li>{@code MISSING_VALUES} : lignes contenant au moins une valeur manquante — rejetées si la
 *       mesure principale manque, conservées sinon (champ laissé vide dans la sortie) ;</li>
 *   <li>{@code OUTLIERS} : valeurs négatives, AQI hors [0 ; 500] ou coordonnées hors globe ;</li>
 *   <li>{@code INVALID_ROWS} : formats invalides (date non ISO, nombre mal formé, ligne
 *       incohérente avec l'en-tête) ;</li>
 *   <li>{@code SKIPPED_HOURLY_ROWS} : lignes de fichiers horaires non traitées.</li>
 *   <li>{@code UNKNOWN_POLLUTANT} : lignes dont le Parameter Code ne fait pas partie des quatre
 *       polluants du sujet (conservées, avec le code brut comme nom de polluant).</li>
 * </ul>
 *
 * <p>Usage (options génériques prises en charge via Tool/GenericOptionsParser) :
 * <pre>
 * hadoop jar tp-bigdata.jar bigdata.clean.EpaCleanJob \
 *     [-D mapred.reduce.tasks=N] [-D epa.clean.combiner=true] \
 *     &lt;input.csv[,input2.csv...]&gt; &lt;output&gt;
 * </pre>
 * L'option {@code epa.clean.combiner=true} active un Combiner « meilleur gagné » qui réduit le
 * volume de shuffle : c'est le levier comparé par le harnais de benchmarks J6–J7.
 *
 * <p>Convention de nommage : identifiants et commentaires en français (sans accents dans les
 * identifiants, pour l'encodage) ; restent en anglais les noms imposés — la classe
 * {@code EpaCleanJob} et les compteurs (exigés par le sujet), les méthodes surchargées de
 * Hadoop ({@code setup}, {@code map}, {@code reduce}, {@code run}) et les options {@code -D}.
 */
public class EpaCleanJob extends Configured implements Tool {

  /** Compteurs du prétraitement, alimentés par le Mapper et le Reducer. */
  public enum EpaCounters {
    TOTAL_ROWS,
    VALID_ROWS,
    DUPLICATES,
    MISSING_VALUES,
    OUTLIERS,
    INVALID_ROWS,
    SKIPPED_HOURLY_ROWS,
    UNKNOWN_POLLUTANT
  }

  /** Noms courts des polluants du sujet (Parameter Code EPA -> nom canonique du dépôt). */
  private static final Map<String, String> NOMS_POLLUANTS = new HashMap<>();
  static {
    NOMS_POLLUANTS.put("44201", "ozone");
    NOMS_POLLUANTS.put("88101", "pm25");
    NOMS_POLLUANTS.put("42602", "no2");
    NOMS_POLLUANTS.put("42101", "co");
  }

  /** Colonnes obligatoires, en minuscules, par type de fichier. */
  private static final String[] COLONNES_QUOTIDIEN = {
      "state code", "county code", "site num", "poc", "parameter code", "date local",
      "state name", "county name", "latitude", "longitude", "arithmetic mean"};
  private static final String[] COLONNES_HORAIRE = {
      "state code", "county code", "site num", "poc", "parameter code", "date local", "time local",
      "state name", "county name", "latitude", "longitude", "sample measurement"};

  /**
   * N'accepte que les *.csv (exclut par exemple MANIFEST.tsv d'un répertoire de collecte).
   * Les répertoires sont toujours acceptés : FileInputFormat applique le filtre à l'entrée
   * racine elle-même (globStatus) puis, récursivement, à chaque fichier.
   */
  public static class FiltreCsvSeul implements PathFilter {
    @Override
    public boolean accept(Path chemin) {
      if (chemin.getName().toLowerCase(Locale.ROOT).endsWith(".csv")) {
        return true;
      }
      try {
        return chemin.getFileSystem(new Configuration()).getFileStatus(chemin).isDirectory();
      } catch (IOException e) {
        return false;
      }
    }
  }

  /**
   * Mapper : lit une ligne CSV brute, applique les règles de nettoyage et émet
   * (clé composite de déduplication -> valeur préfixée + ligne TSV du contrat).
   */
  public static class EpaCleanMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cleSortie = new Text();
    private final Text valeurSortie = new Text();

    private boolean estQuotidien;
    private String ligneEnTete;
    private Map<String, Integer> colonnes;

    @Override
    protected void setup(Context contexte) throws IOException {
      FileSplit segment = (FileSplit) contexte.getInputSplit();
      Path cheminFichier = segment.getPath();
      String nomFichier = cheminFichier.getName().toLowerCase(Locale.ROOT);
      estQuotidien = !nomFichier.startsWith("hourly_");

      // L'en-tête est relu au début du fichier : chaque segment (split) connaît ainsi les
      // colonnes par leur nom (l'ordre et le libellé des colonnes varient selon l'année).
      FileSystem systemeFichier = cheminFichier.getFileSystem(contexte.getConfiguration());
      try (BufferedReader lecteur =
               new BufferedReader(
                   new InputStreamReader(systemeFichier.open(cheminFichier), StandardCharsets.UTF_8))) {
        ligneEnTete = lecteur.readLine();
      }
      if (ligneEnTete == null) {
        throw new IOException("Fichier vide : " + cheminFichier);
      }
      colonnes = new HashMap<>();
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(ligneEnTete))) {
        CSVRecord entete = analyseur.getRecords().get(0);
        for (int i = 0; i < entete.size(); i++) {
          colonnes.put(entete.get(i).trim().toLowerCase(Locale.ROOT), i);
        }
      }
      for (String colonneRequise : (estQuotidien ? COLONNES_QUOTIDIEN : COLONNES_HORAIRE)) {
        if (!colonnes.containsKey(colonneRequise)) {
          throw new IOException("Colonne obligatoire manquante dans " + cheminFichier
              + " : " + colonneRequise);
        }
      }
    }

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {

      String ligneBrute = ligne.toString();
      if (ligneBrute.trim().isEmpty()) {
        return; // ligne vide
      }
      if (ligneBrute.trim().equals(ligneEnTete.trim())) {
        return; // en-tête (uniquement le premier segment du fichier)
      }
      if (!estQuotidien) {
        // Les horaires suivent un autre traitement (volume de benchmark) : sautés ici.
        contexte.getCounter(EpaCounters.SKIPPED_HOURLY_ROWS).increment(1);
        return;
      }

      List<CSVRecord> enregistrements;
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(ligneBrute))) {
        enregistrements = analyseur.getRecords();
      } catch (IOException e) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }
      if (enregistrements.size() != 1) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }
      CSVRecord enregistrement = enregistrements.get(0);
      if (enregistrement.size() != colonnes.size()) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }
      contexte.getCounter(EpaCounters.TOTAL_ROWS).increment(1);

      String dateLocale = lireChamp(enregistrement, "date local");
      String codeEtat = lireChamp(enregistrement, "state code");
      String codeComte = lireChamp(enregistrement, "county code");
      String numeroSite = lireChamp(enregistrement, "site num");
      String poc = lireChamp(enregistrement, "poc");
      String codeParametre = lireChamp(enregistrement, "parameter code");
      String etat = lireChamp(enregistrement, "state name");
      String comte = lireChamp(enregistrement, "county name");
      String latitudeTexte = lireChamp(enregistrement, "latitude");
      String longitudeTexte = lireChamp(enregistrement, "longitude");
      String moyenneTexte = lireChamp(enregistrement, "arithmetic mean");
      String maximumTexte = lireChamp(enregistrement, "1st max value");
      String aqiTexte = lireChamp(enregistrement, "aqi");
      String derniereMiseAJour = lireChamp(enregistrement, "date of last change");

      // 1. Date ISO valide
      try {
        LocalDate.parse(dateLocale);
      } catch (DateTimeParseException e) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }

      // 2. Champs obligatoires présents
      if (codeEtat.isEmpty() || codeComte.isEmpty() || numeroSite.isEmpty() || poc.isEmpty()
          || codeParametre.isEmpty() || etat.isEmpty() || comte.isEmpty()
          || latitudeTexte.isEmpty() || longitudeTexte.isEmpty() || moyenneTexte.isEmpty()) {
        contexte.getCounter(EpaCounters.MISSING_VALUES).increment(1);
        return;
      }

      // 3. Valeurs optionnelles manquantes (1st Max Value / AQI) : ligne conservée, champ vide
      if (maximumTexte.isEmpty() || aqiTexte.isEmpty()) {
        contexte.getCounter(EpaCounters.MISSING_VALUES).increment(1);
      }

      // 4. Nombres bien formés
      double moyenne = analyserDoubleOuNaN(moyenneTexte);
      boolean maximumPresent = !maximumTexte.isEmpty();
      double maximum = maximumPresent ? analyserDoubleOuNaN(maximumTexte) : 0.0;
      double latitudeNum = analyserDoubleOuNaN(latitudeTexte);
      double longitudeNum = analyserDoubleOuNaN(longitudeTexte);
      long aqi = -1;
      boolean aqiPresent = !aqiTexte.isEmpty();
      try {
        if (aqiPresent) {
          aqi = Long.parseLong(aqiTexte);
        }
      } catch (NumberFormatException e) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }
      if (Double.isNaN(moyenne) || (maximumPresent && Double.isNaN(maximum))
          || Double.isNaN(latitudeNum) || Double.isNaN(longitudeNum)) {
        contexte.getCounter(EpaCounters.INVALID_ROWS).increment(1);
        return;
      }

      // 5. Plages physiques (outliers)
      if (moyenne < 0 || (maximumPresent && maximum < 0) || (aqiPresent && (aqi < 0 || aqi > 500))
          || latitudeNum < -90 || latitudeNum > 90
          || longitudeNum < -180 || longitudeNum > 180) {
        contexte.getCounter(EpaCounters.OUTLIERS).increment(1);
        return;
      }

      String nomPolluant = NOMS_POLLUANTS.get(codeParametre);
      if (nomPolluant == null) {
        nomPolluant = codeParametre; // conservé tel quel, signalé pour le rapport
        contexte.getCounter(EpaCounters.UNKNOWN_POLLUTANT).increment(1);
      }

      // Sortie : clé composite de déduplication -> préfixe de priorité + ligne TSV du contrat.
      // Préfixe "AQI présent (0/1)\tDate of Last Change" : permet au Reducer de choisir de
      // façon déterministe la meilleure observation d'une clé (cf. MeilleurGagneBase).
      cleSortie.set(String.join("|", codeEtat, codeComte, numeroSite, poc, codeParametre, dateLocale));
      valeurSortie.set((aqiTexte.isEmpty() ? "0" : "1") + "\t" + derniereMiseAJour + "\t"
          + String.join("\t", dateLocale, nomPolluant, etat, comte, latitudeTexte, longitudeTexte,
              moyenneTexte, maximumTexte, aqiTexte));
      contexte.write(cleSortie, valeurSortie);
    }

    /** Analyse un double ; retourne NaN si la valeur est mal formée ou non finie (Infini). */
    private static double analyserDoubleOuNaN(String texte) {
      try {
        double nombre = Double.parseDouble(texte);
        return Double.isFinite(nombre) ? nombre : Double.NaN;
      } catch (NumberFormatException e) {
        return Double.NaN;
      }
    }

    /** Lit un champ par son nom d'en-tête (sans casse), chaîne vide si absent. */
    private String lireChamp(CSVRecord enregistrement, String colonne) {
      Integer index = colonnes.get(colonne);
      return (index != null && index < enregistrement.size())
          ? enregistrement.get(index).trim() : "";
    }
  }

  /**
   * Base partagée par le Combiner et le Reducer : pour chaque clé composite, sélectionne le
   * meilleur enregistrement de façon <b>indépendante de l'ordre d'arrivée au shuffle</b> :
   * <ol>
   *   <li>préférence à la ligne dont l'AQI est renseigné (un seul standard la porte en général :
   *       ex. le CO quotidien porte l'AQI sur la durée « 8-HR ») ;</li>
   *   <li>à égalité, révision la plus récente ({@code Date of Last Change}, tri ISO) ;</li>
   *   <li>à égalité, ligne TSV lexicographiquement minimale.</li>
   * </ol>
   * Les enregistrements non retenus sont comptés comme {@code DUPLICATES}.
   * Le Mapper préfixe chaque valeur par {@code AQI_présent(0/1)\tDate_of_Last_Change\t}.
   */
  abstract static class MeilleurGagneBase<KEYOUT> extends Reducer<Text, Text, KEYOUT, Text> {

    protected final Text resultat = new Text();

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String meilleurAqiPresent = null;
      String meilleureRevision = null;
      String meilleureLigne = null;
      String meilleureValeur = null;
      long nbDoublons = 0;

      for (Text valeur : valeurs) {
        String brute = valeur.toString();
        int premiereTabulation = brute.indexOf('\t');
        int secondeTabulation = brute.indexOf('\t', premiereTabulation + 1);
        String aqiPresent = premiereTabulation > 0 ? brute.substring(0, premiereTabulation) : "0";
        String revision = secondeTabulation > premiereTabulation
            ? brute.substring(premiereTabulation + 1, secondeTabulation) : "";
        String ligneTsv = secondeTabulation > premiereTabulation
            ? brute.substring(secondeTabulation + 1) : brute;

        boolean estMeilleur;
        if (meilleureLigne == null) {
          estMeilleur = true;
        } else {
          int comparaison = aqiPresent.compareTo(meilleurAqiPresent);
          if (comparaison == 0) {
            comparaison = revision.compareTo(meilleureRevision); // tri ISO : la plus récente gagne
          }
          if (comparaison == 0) {
            comparaison = -ligneTsv.compareTo(meilleureLigne); // à égalité, la ligne minimale gagne
          }
          estMeilleur = comparaison > 0;
        }
        if (estMeilleur) {
          if (meilleureValeur != null) {
            nbDoublons++;
          }
          meilleurAqiPresent = aqiPresent;
          meilleureRevision = revision;
          meilleureLigne = ligneTsv;
          meilleureValeur = brute;
        } else {
          nbDoublons++;
        }
      }

      contexte.getCounter(EpaCounters.DUPLICATES).increment(nbDoublons);
      resultat.set(meilleureValeur);
      ecrireResultat(cle, resultat, contexte);
    }

    /**
     * Le Combiner réémet la valeur <b>avec son préfixe</b> (le Reducer final doit pouvoir
     * rejouer la sélection entre les valeurs venant de plusieurs maps) ; le Reducer final
     * retire le préfixe et écrit une seule ligne TSV par clé, en incrémentant VALID_ROWS.
     */
    protected abstract void ecrireResultat(Text cle, Text valeurBrute, Context contexte)
        throws IOException, InterruptedException;
  }

  /**
   * Combiner optionnel : applique la sélection « meilleur gagné » au sein de chaque map pour
   * réduire le volume de shuffle (la valeur garde son préfixe, le Reducer refera le choix final).
   */
  public static class MeilleurGagneCombiner extends MeilleurGagneBase<Text> {

    @Override
    protected void ecrireResultat(Text cle, Text valeurBrute, Context contexte)
        throws IOException, InterruptedException {
      contexte.write(cle, valeurBrute);
    }
  }

  /**
   * Reducer : applique la sélection « meilleur gagné » entre les valeurs reçues de toutes les
   * maps et écrit une seule observation TSV par clé composite. VALID_ROWS = observations écrites.
   */
  public static class MeilleurGagneReducer extends MeilleurGagneBase<NullWritable> {

    @Override
    protected void ecrireResultat(Text cle, Text valeurBrute, Context contexte)
        throws IOException, InterruptedException {
      String brute = valeurBrute.toString();
      int premiereTabulation = brute.indexOf('\t');
      int secondeTabulation = brute.indexOf('\t', premiereTabulation + 1);
      resultat.set(secondeTabulation > premiereTabulation
          ? brute.substring(secondeTabulation + 1) : brute);
      contexte.write(NullWritable.get(), resultat);
      contexte.getCounter(EpaCounters.VALID_ROWS).increment(1);
    }
  }

  @Override
  public int run(String[] arguments) throws Exception {
    Configuration configuration = getConf();
    String[] argumentsRestants = new GenericOptionsParser(configuration, arguments).getRemainingArgs();
    if (argumentsRestants.length != 2) {
      System.err.println("Usage : hadoop jar tp-bigdata.jar bigdata.clean.EpaCleanJob"
          + " [-D mapred.reduce.tasks=N] [-D epa.clean.combiner=true] <input.csv[,csv...]> <output>");
      ToolRunner.printGenericCommandUsage(System.err);
      return 2;
    }

    Job tacheMapReduce = Job.getInstance(configuration, "EpaCleanJob");
    tacheMapReduce.setJarByClass(EpaCleanJob.class);
    tacheMapReduce.setInputFormatClass(TextInputFormat.class);

    tacheMapReduce.setMapperClass(EpaCleanMapper.class);
    if (configuration.getBoolean("epa.clean.combiner", false)) {
      tacheMapReduce.setCombinerClass(MeilleurGagneCombiner.class);
    }
    tacheMapReduce.setReducerClass(MeilleurGagneReducer.class);

    tacheMapReduce.setMapOutputKeyClass(Text.class);
    tacheMapReduce.setMapOutputValueClass(Text.class);
    tacheMapReduce.setOutputKeyClass(NullWritable.class);
    tacheMapReduce.setOutputValueClass(Text.class);

    FileInputFormat.setInputPathFilter(tacheMapReduce, FiltreCsvSeul.class);
    FileInputFormat.addInputPaths(tacheMapReduce, argumentsRestants[0]);
    FileOutputFormat.setOutputPath(tacheMapReduce, new Path(argumentsRestants[1]));

    return tacheMapReduce.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] arguments) throws Exception {
    System.exit(ToolRunner.run(new EpaCleanJob(), arguments));
  }
}
