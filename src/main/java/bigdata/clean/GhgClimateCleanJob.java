package bigdata.clean;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
 * Job MapReduce de pretraitement des donnees GES (OWID) et Climat (FAOSTAT).
 *
 * <p>Produit deux jeux de donnees conformes au contrat TSV du depot (sans en-tete, sans guillemets,
 * separateur tabulation) :
 * <ul>
 *   <li>{@code owid_clean/} : {@code iso_code\tcountry\tyear\tco2\tco2_per_capita\ttotal_ghg\t
 *       methane\tnitrous_oxide\tcoal\toil\tgas\tcement\tflaring\tluc\ttemp_from_ghg}</li>
 *   <li>{@code fao_clean/} : {@code country\tyear\tmonth\ttemp_change}</li>
 * </ul>
 *
 * <p>Regles de nettoyage appliquees :
 * <ul>
 *   <li>OWID : filtrage des entites agregees (iso_code vide ou prefixe {@code OWID_}), validation
 *       des annees et valeurs numeriques (rejet des emissions fossiles negatives, conservation des
 *       valeurs negatives legitimes pour {@code land_use_change_co2}, {@code total_ghg} et
 *       {@code temperature_change_from_ghg}), deduplication deterministe sur {@code iso_code|year}.</li>
 *   <li>FAOSTAT : conservation de {@code Element == "Temperature change"} et des 12 mois
 *       calendaires (normalises en {@code 01..12}, exclusion des agregats saisonniers et annuels
 *       pour eviter le double comptage), exclusion des agregats regionaux ({@code Area Code >= 5000})
 *       sauf {@code World} (code 5000, serie mondiale ponderee par surface), exclusion du doublon
 *       {@code China, mainland} (code 41) au profit de {@code China} (code 351), normalisation des
 *       noms de pays FAOSTAT vers les noms canoniques OWID pour la jointure, depivotage des
 *       colonnes {@code Y1961..Y2025} en ignorant les drapeaux {@code Y...F}, filtrage des
 *       anomalies aberrantes hors [-25 ; +25] degres C, deduplication deterministe sur
 *       {@code country|year|month}.</li>
 * </ul>
 *
 * <p>Usage :
 * <pre>
 * # Mode complet (defaut) : produit <output_base>/owid_clean et <output_base>/fao_clean
 * hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob \
 *     [-D mapred.reduce.tasks=N] [-D ghg.clean.combiner=true] \
 *     <owid_co2.csv> <faostat_temperature_change.csv> <output_base>
 *
 * # Mode unitaire OWID uniquement :
 * hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob \
 *     -D ghg.clean.mode=owid <owid_co2.csv> <owid_clean_output>
 *
 * # Mode unitaire FAOSTAT uniquement :
 * hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob \
 *     -D ghg.clean.mode=fao <faostat_temperature_change.csv> <fao_clean_output>
 * </pre>
 */
public class GhgClimateCleanJob extends Configured implements Tool {

  /** Compteurs Hadoop pour le suivi qualitatif du pretraitement OWID et FAOSTAT. */
  public enum GhgCleanCounters {
    OWID_TOTAL_ROWS,
    OWID_VALID_ROWS,
    OWID_SKIPPED_AGGREGATES,
    OWID_DUPLICATES,
    OWID_MISSING_VALUES,
    OWID_OUTLIERS,
    OWID_INVALID_ROWS,
    FAO_TOTAL_ROWS,
    FAO_SKIPPED_NON_TEMP,
    FAO_SKIPPED_NON_MONTHLY,
    FAO_SKIPPED_AGGREGATES,
    FAO_TOTAL_CELLS,
    FAO_VALID_ROWS,
    FAO_MISSING_VALUES,
    FAO_OUTLIERS,
    FAO_INVALID_CELLS,
    FAO_DUPLICATES
  }

  /** Colonnes obligatoires dans le CSV OWID. */
  private static final String[] COLONNES_OWID_REQUISES = {
      "iso_code", "country", "year", "co2", "co2_per_capita", "total_ghg",
      "methane", "nitrous_oxide", "coal_co2", "oil_co2", "gas_co2",
      "cement_co2", "flaring_co2", "land_use_change_co2", "temperature_change_from_ghg"
  };

  /** Correspondance mois anglais FAOSTAT -> numero sur 2 chiffres (01..12). */
  private static final Map<String, String> MOIS_CALENDAIRES = new HashMap<>();
  static {
    MOIS_CALENDAIRES.put("january", "01");
    MOIS_CALENDAIRES.put("february", "02");
    MOIS_CALENDAIRES.put("march", "03");
    MOIS_CALENDAIRES.put("april", "04");
    MOIS_CALENDAIRES.put("may", "05");
    MOIS_CALENDAIRES.put("june", "06");
    MOIS_CALENDAIRES.put("july", "07");
    MOIS_CALENDAIRES.put("august", "08");
    MOIS_CALENDAIRES.put("september", "09");
    MOIS_CALENDAIRES.put("october", "10");
    MOIS_CALENDAIRES.put("november", "11");
    MOIS_CALENDAIRES.put("december", "12");
  }

  /**
   * Normalisation des noms de pays FAOSTAT vers le nom canonique OWID.
   * Permet d'aligner plus de 30 pays majeurs (USA, Russie, Royaume-Uni, Iran,
   * Corée du Sud, Vietnam, Turquie, etc.) lors de la jointure sur (country, year).
   */
  private static final Map<String, String> NORMALISATION_PAYS_FAO = new HashMap<>();
  static {
    NORMALISATION_PAYS_FAO.put("Bolivia (Plurinational State of)", "Bolivia");
    NORMALISATION_PAYS_FAO.put("Brunei Darussalam", "Brunei");
    NORMALISATION_PAYS_FAO.put("Cabo Verde", "Cape Verde");
    NORMALISATION_PAYS_FAO.put("China, Hong Kong SAR", "Hong Kong");
    NORMALISATION_PAYS_FAO.put("China, Macao SAR", "Macao");
    NORMALISATION_PAYS_FAO.put("China, Taiwan Province of", "Taiwan");
    NORMALISATION_PAYS_FAO.put("C\u00f4te d'Ivoire", "Cote d'Ivoire");
    NORMALISATION_PAYS_FAO.put("Democratic People's Republic of Korea", "North Korea");
    NORMALISATION_PAYS_FAO.put("Democratic Republic of the Congo", "Democratic Republic of Congo");
    NORMALISATION_PAYS_FAO.put("Holy See", "Vatican");
    NORMALISATION_PAYS_FAO.put("Iran (Islamic Republic of)", "Iran");
    NORMALISATION_PAYS_FAO.put("Lao People's Democratic Republic", "Laos");
    NORMALISATION_PAYS_FAO.put("Micronesia (Federated States of)", "Micronesia (country)");
    NORMALISATION_PAYS_FAO.put("Netherlands (Kingdom of the)", "Netherlands");
    NORMALISATION_PAYS_FAO.put("Republic of Korea", "South Korea");
    NORMALISATION_PAYS_FAO.put("Republic of Moldova", "Moldova");
    NORMALISATION_PAYS_FAO.put("Russian Federation", "Russia");
    NORMALISATION_PAYS_FAO.put("R\u00e9union", "Reunion");
    NORMALISATION_PAYS_FAO.put("Syrian Arab Republic", "Syria");
    NORMALISATION_PAYS_FAO.put("Timor-Leste", "East Timor");
    NORMALISATION_PAYS_FAO.put("T\u00fcrkiye", "Turkey");
    NORMALISATION_PAYS_FAO.put("United Kingdom of Great Britain and Northern Ireland", "United Kingdom");
    NORMALISATION_PAYS_FAO.put("United Republic of Tanzania", "Tanzania");
    NORMALISATION_PAYS_FAO.put("United States of America", "United States");
    NORMALISATION_PAYS_FAO.put("Venezuela (Bolivarian Republic of)", "Venezuela");
    NORMALISATION_PAYS_FAO.put("Viet Nam", "Vietnam");
    NORMALISATION_PAYS_FAO.put("Wallis and Futuna Islands", "Wallis and Futuna");
  }

  /** Utilitaire commun de lecture d'en-tete CSV en debut de fichier (robuste multi-splits). */
  private static String lirePremiereLigne(Path chemin, Configuration conf) throws IOException {
    FileSystem fs = chemin.getFileSystem(conf);
    try (BufferedReader lecteur = new BufferedReader(
        new InputStreamReader(fs.open(chemin), StandardCharsets.UTF_8))) {
      String ligne = lecteur.readLine();
      if (ligne != null && ligne.startsWith("\uFEFF")) {
        ligne = ligne.substring(1);
      }
      return ligne;
    }
  }

  /** Parse un double fini ; retourne NaN en cas de format invalide ou Infini. */
  private static double analyserDoubleOuNaN(String texte) {
    try {
      double valeur = Double.parseDouble(texte);
      return Double.isFinite(valeur) ? valeur : Double.NaN;
    } catch (NumberFormatException e) {
      return Double.NaN;
    }
  }

  /**
   * Mapper OWID : filtre les agregats non-pays, valide les champs numeriques et emet
   * {@code (iso_code|year -> ligne TSV 15 colonnes)}.
   */
  public static class OwidCleanMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text cleSortie = new Text();
    private final Text valeurSortie = new Text();
    private String ligneEnTete;
    private Map<String, Integer> colonnes;

    @Override
    protected void setup(Context contexte) throws IOException {
      FileSplit segment = (FileSplit) contexte.getInputSplit();
      Path cheminFichier = segment.getPath();
      ligneEnTete = lirePremiereLigne(cheminFichier, contexte.getConfiguration());
      if (ligneEnTete == null) {
        throw new IOException("Fichier OWID vide : " + cheminFichier);
      }
      colonnes = new HashMap<>();
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(ligneEnTete))) {
        CSVRecord entete = analyseur.getRecords().get(0);
        for (int i = 0; i < entete.size(); i++) {
          colonnes.put(entete.get(i).trim().toLowerCase(Locale.ROOT), i);
        }
      }
      for (String col : COLONNES_OWID_REQUISES) {
        if (!colonnes.containsKey(col)) {
          throw new IOException("Colonne OWID obligatoire manquante dans " + cheminFichier
              + " : " + col);
        }
      }
    }

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String brute = ligne.toString();
      if (brute.startsWith("\uFEFF")) {
        brute = brute.substring(1);
      }
      if (brute.trim().isEmpty() || brute.trim().equals(ligneEnTete.trim())) {
        return;
      }

      List<CSVRecord> enregistrements;
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(brute))) {
        enregistrements = analyseur.getRecords();
      } catch (IOException e) {
        contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
        return;
      }
      if (enregistrements.size() != 1) {
        contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
        return;
      }
      CSVRecord rec = enregistrements.get(0);
      contexte.getCounter(GhgCleanCounters.OWID_TOTAL_ROWS).increment(1);

      String isoCode = lireChamp(rec, "iso_code");
      String pays = lireChamp(rec, "country");
      String anneeTexte = lireChamp(rec, "year");

      // Filtrage des entites agregees (World, continents, groupes de revenus, etc.)
      if (isoCode.isEmpty() || isoCode.startsWith("OWID_")) {
        contexte.getCounter(GhgCleanCounters.OWID_SKIPPED_AGGREGATES).increment(1);
        return;
      }
      if (pays.isEmpty() || anneeTexte.isEmpty()) {
        contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
        return;
      }

      int annee;
      try {
        annee = Integer.parseInt(anneeTexte);
      } catch (NumberFormatException e) {
        contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
        return;
      }
      if (annee < 1750 || annee > 2100) {
        contexte.getCounter(GhgCleanCounters.OWID_OUTLIERS).increment(1);
        return;
      }

      // Champs strictement positifs ou nuls (emissions fossiles et gaz hors puits LUC)
      String[] champsPositifs = {
          lireChamp(rec, "co2"),
          lireChamp(rec, "co2_per_capita"),
          lireChamp(rec, "methane"),
          lireChamp(rec, "nitrous_oxide"),
          lireChamp(rec, "coal_co2"),
          lireChamp(rec, "oil_co2"),
          lireChamp(rec, "gas_co2"),
          lireChamp(rec, "cement_co2"),
          lireChamp(rec, "flaring_co2")
      };

      // Champs pouvant etre legitimement negatifs (puits de carbone ou refroidissement)
      String totalGhg = lireChamp(rec, "total_ghg");
      String luc = lireChamp(rec, "land_use_change_co2");
      String tempFromGhg = lireChamp(rec, "temperature_change_from_ghg");

      boolean aValeurManquante = false;
      for (String champ : champsPositifs) {
        if (champ.isEmpty()) {
          aValeurManquante = true;
        } else {
          double val = analyserDoubleOuNaN(champ);
          if (Double.isNaN(val)) {
            contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
            return;
          }
          if (val < 0.0) {
            contexte.getCounter(GhgCleanCounters.OWID_OUTLIERS).increment(1);
            return;
          }
        }
      }

      String[] champsSignes = {totalGhg, luc, tempFromGhg};
      for (String champ : champsSignes) {
        if (champ.isEmpty()) {
          aValeurManquante = true;
        } else {
          double val = analyserDoubleOuNaN(champ);
          if (Double.isNaN(val)) {
            contexte.getCounter(GhgCleanCounters.OWID_INVALID_ROWS).increment(1);
            return;
          }
        }
      }

      if (aValeurManquante) {
        contexte.getCounter(GhgCleanCounters.OWID_MISSING_VALUES).increment(1);
      }

      // Contrat TSV owid_clean/ (15 colonnes) :
      // iso_code, country, year, co2, co2_per_capita, total_ghg, methane, nitrous_oxide,
      // coal, oil, gas, cement, flaring, luc, temp_from_ghg
      String paysPropre = pays.replace('\t', ' ');
      cleSortie.set(isoCode + "|" + anneeTexte);
      valeurSortie.set(String.join("\t",
          isoCode, paysPropre, anneeTexte,
          champsPositifs[0], // co2
          champsPositifs[1], // co2_per_capita
          totalGhg,
          champsPositifs[2], // methane
          champsPositifs[3], // nitrous_oxide
          champsPositifs[4], // coal
          champsPositifs[5], // oil
          champsPositifs[6], // gas
          champsPositifs[7], // cement
          champsPositifs[8], // flaring
          luc,
          tempFromGhg));
      contexte.write(cleSortie, valeurSortie);
    }

    private String lireChamp(CSVRecord rec, String nom) {
      Integer idx = colonnes.get(nom);
      return (idx != null && idx < rec.size()) ? rec.get(idx).trim() : "";
    }
  }

  /**
   * Mapper FAOSTAT : filtre sur {@code Element == "Temperature change"} et les 12 mois calendaires,
   * normalise les noms de pays vers OWID, depivote les colonnes {@code Y1961..Y2025} en ignorant
   * les colonnes de drapeau {@code Y...F}, et emet {@code (country|year|month -> ligne TSV 4 colonnes)}.
   */
  public static class FaoCleanMapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final class ColonneAnnee {
      final int index;
      final String annee;

      ColonneAnnee(int index, String annee) {
        this.index = index;
        this.annee = annee;
      }
    }

    private final Text cleSortie = new Text();
    private final Text valeurSortie = new Text();
    private String ligneEnTete;
    private int idxAreaCode = -1;
    private int idxArea = -1;
    private int idxMonths = -1;
    private int idxElement = -1;
    private List<ColonneAnnee> colonnesAnnees;

    @Override
    protected void setup(Context contexte) throws IOException {
      FileSplit segment = (FileSplit) contexte.getInputSplit();
      Path cheminFichier = segment.getPath();
      ligneEnTete = lirePremiereLigne(cheminFichier, contexte.getConfiguration());
      if (ligneEnTete == null) {
        throw new IOException("Fichier FAOSTAT vide : " + cheminFichier);
      }
      colonnesAnnees = new ArrayList<>();
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(ligneEnTete))) {
        CSVRecord entete = analyseur.getRecords().get(0);
        for (int i = 0; i < entete.size(); i++) {
          String nomBrut = entete.get(i).trim();
          String nomMin = nomBrut.toLowerCase(Locale.ROOT);
          if ("area code".equals(nomMin)) {
            idxAreaCode = i;
          } else if ("area".equals(nomMin)) {
            idxArea = i;
          } else if ("months".equals(nomMin)) {
            idxMonths = i;
          } else if ("element".equals(nomMin)) {
            idxElement = i;
          } else if (nomBrut.length() == 5 && nomBrut.charAt(0) == 'Y') {
            String anneeCandidate = nomBrut.substring(1);
            boolean queChiffres = true;
            for (int c = 0; c < anneeCandidate.length(); c++) {
              if (!Character.isDigit(anneeCandidate.charAt(c))) {
                queChiffres = false;
                break;
              }
            }
            if (queChiffres) {
              colonnesAnnees.add(new ColonneAnnee(i, anneeCandidate));
            }
          }
        }
      }
      if (idxAreaCode < 0 || idxArea < 0 || idxMonths < 0 || idxElement < 0
          || colonnesAnnees.isEmpty()) {
        throw new IOException("En-tete FAOSTAT invalide dans " + cheminFichier);
      }
    }

    @Override
    protected void map(LongWritable decalage, Text ligne, Context contexte)
        throws IOException, InterruptedException {
      String brute = ligne.toString();
      if (brute.startsWith("\uFEFF")) {
        brute = brute.substring(1);
      }
      if (brute.trim().isEmpty() || brute.trim().equals(ligneEnTete.trim())) {
        return;
      }

      List<CSVRecord> enregistrements;
      try (CSVParser analyseur = CSVFormat.DEFAULT.parse(new StringReader(brute))) {
        enregistrements = analyseur.getRecords();
      } catch (IOException e) {
        contexte.getCounter(GhgCleanCounters.FAO_INVALID_CELLS).increment(1);
        return;
      }
      if (enregistrements.size() != 1) {
        contexte.getCounter(GhgCleanCounters.FAO_INVALID_CELLS).increment(1);
        return;
      }
      CSVRecord rec = enregistrements.get(0);
      contexte.getCounter(GhgCleanCounters.FAO_TOTAL_ROWS).increment(1);

      String element = lireIndex(rec, idxElement);
      if (!"Temperature change".equalsIgnoreCase(element)) {
        contexte.getCounter(GhgCleanCounters.FAO_SKIPPED_NON_TEMP).increment(1);
        return;
      }

      String moisBrut = lireIndex(rec, idxMonths).toLowerCase(Locale.ROOT);
      String moisNormalise = MOIS_CALENDAIRES.get(moisBrut);
      if (moisNormalise == null) {
        contexte.getCounter(GhgCleanCounters.FAO_SKIPPED_NON_MONTHLY).increment(1);
        return;
      }

      String areaCodeTexte = lireIndex(rec, idxAreaCode);
      String areaBrut = lireIndex(rec, idxArea);
      int areaCode;
      try {
        areaCode = Integer.parseInt(areaCodeTexte);
      } catch (NumberFormatException e) {
        contexte.getCounter(GhgCleanCounters.FAO_INVALID_CELLS).increment(1);
        return;
      }

      // Exclusion des agregats regionaux FAOSTAT (code >= 5000) sauf World (5000)
      // et exclusion de China, mainland (41) pour eviter un doublon avec China (351).
      if ((areaCode >= 5000 && areaCode != 5000) || areaCode == 41) {
        contexte.getCounter(GhgCleanCounters.FAO_SKIPPED_AGGREGATES).increment(1);
        return;
      }

      String paysNormalise = NORMALISATION_PAYS_FAO.get(areaBrut);
      if (paysNormalise == null) {
        paysNormalise = areaBrut;
      }
      paysNormalise = paysNormalise.replace('\t', ' ');

      // Depivotage du format large (Y1961..Y2025) vers le format long (country, year, month, temp)
      for (ColonneAnnee colAnnee : colonnesAnnees) {
        contexte.getCounter(GhgCleanCounters.FAO_TOTAL_CELLS).increment(1);
        String valeurTexte = lireIndex(rec, colAnnee.index);
        if (valeurTexte.isEmpty()) {
          contexte.getCounter(GhgCleanCounters.FAO_MISSING_VALUES).increment(1);
          continue;
        }
        double anomalie = analyserDoubleOuNaN(valeurTexte);
        if (Double.isNaN(anomalie)) {
          contexte.getCounter(GhgCleanCounters.FAO_INVALID_CELLS).increment(1);
          continue;
        }
        // Verification plage physique raisonnable d'anomalie mensuelle (degres C)
        if (anomalie < -25.0 || anomalie > 25.0) {
          contexte.getCounter(GhgCleanCounters.FAO_OUTLIERS).increment(1);
          continue;
        }

        cleSortie.set(paysNormalise + "|" + colAnnee.annee + "|" + moisNormalise);
        valeurSortie.set(String.join("\t", paysNormalise, colAnnee.annee, moisNormalise,
            String.format(Locale.ROOT, "%.6f", anomalie)));
        contexte.write(cleSortie, valeurSortie);
      }
    }

    private String lireIndex(CSVRecord rec, int idx) {
      return (idx >= 0 && idx < rec.size()) ? rec.get(idx).trim() : "";
    }
  }

  /**
   * Combiner deterministe generique de deduplication : conserve la ligne lexicographiquement
   * minimale pour chaque cle et comptabilise les doublons elimines localement.
   */
  public static class DedupCombiner extends Reducer<Text, Text, Text, Text> {

    private final Text resultat = new Text();
    private GhgCleanCounters compteurDoublons;

    @Override
    protected void setup(Context contexte) {
      String cible = contexte.getConfiguration().get("ghg.clean.target", "owid");
      compteurDoublons = "fao".equals(cible)
          ? GhgCleanCounters.FAO_DUPLICATES : GhgCleanCounters.OWID_DUPLICATES;
    }

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String meilleure = null;
      long doublons = 0;
      for (Text v : valeurs) {
        String s = v.toString();
        if (meilleure == null) {
          meilleure = s;
        } else {
          doublons++;
          if (s.compareTo(meilleure) < 0) {
            meilleure = s;
          }
        }
      }
      if (doublons > 0) {
        contexte.getCounter(compteurDoublons).increment(doublons);
      }
      if (meilleure != null) {
        resultat.set(meilleure);
        contexte.write(cle, resultat);
      }
    }
  }

  /**
   * Reducer final de deduplication : ecrit une seule ligne TSV par cle et met a jour les compteurs
   * VALID_ROWS et DUPLICATES.
   */
  public static class DedupReducer extends Reducer<Text, Text, NullWritable, Text> {

    private final Text resultat = new Text();
    private GhgCleanCounters compteurValides;
    private GhgCleanCounters compteurDoublons;

    @Override
    protected void setup(Context contexte) {
      String cible = contexte.getConfiguration().get("ghg.clean.target", "owid");
      if ("fao".equals(cible)) {
        compteurValides = GhgCleanCounters.FAO_VALID_ROWS;
        compteurDoublons = GhgCleanCounters.FAO_DUPLICATES;
      } else {
        compteurValides = GhgCleanCounters.OWID_VALID_ROWS;
        compteurDoublons = GhgCleanCounters.OWID_DUPLICATES;
      }
    }

    @Override
    protected void reduce(Text cle, Iterable<Text> valeurs, Context contexte)
        throws IOException, InterruptedException {
      String meilleure = null;
      long doublons = 0;
      for (Text v : valeurs) {
        String s = v.toString();
        if (meilleure == null) {
          meilleure = s;
        } else {
          doublons++;
          if (s.compareTo(meilleure) < 0) {
            meilleure = s;
          }
        }
      }
      if (doublons > 0) {
        contexte.getCounter(compteurDoublons).increment(doublons);
      }
      if (meilleure != null) {
        resultat.set(meilleure);
        contexte.write(NullWritable.get(), resultat);
        contexte.getCounter(compteurValides).increment(1);
      }
    }
  }

  private boolean executerSousJob(Configuration baseConf, String cible, String nomJob,
      Class<? extends Mapper> mapperClass, String entree, String sortie) throws Exception {
    Configuration conf = new Configuration(baseConf);
    conf.set("ghg.clean.target", cible);

    Job job = Job.getInstance(conf, nomJob);
    job.setJarByClass(GhgClimateCleanJob.class);
    job.setInputFormatClass(TextInputFormat.class);
    job.setMapperClass(mapperClass);
    if (conf.getBoolean("ghg.clean.combiner", false)) {
      job.setCombinerClass(DedupCombiner.class);
    }
    job.setReducerClass(DedupReducer.class);

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(NullWritable.class);
    job.setOutputValueClass(Text.class);

    FileInputFormat.addInputPaths(job, entree);
    FileOutputFormat.setOutputPath(job, new Path(sortie));
    return job.waitForCompletion(true);
  }

  @Override
  public int run(String[] arguments) throws Exception {
    Configuration conf = getConf();
    String[] args = new GenericOptionsParser(conf, arguments).getRemainingArgs();
    String mode = conf.get("ghg.clean.mode", "both").toLowerCase(Locale.ROOT);

    if ("owid".equals(mode)) {
      if (args.length != 2) {
        afficherUsage();
        return 2;
      }
      return executerSousJob(conf, "owid", "GhgClimateCleanJob-OWID",
          OwidCleanMapper.class, args[0], args[1]) ? 0 : 1;
    } else if ("fao".equals(mode)) {
      if (args.length != 2) {
        afficherUsage();
        return 2;
      }
      return executerSousJob(conf, "fao", "GhgClimateCleanJob-FAOSTAT",
          FaoCleanMapper.class, args[0], args[1]) ? 0 : 1;
    } else if ("both".equals(mode)) {
      if (args.length != 3) {
        afficherUsage();
        return 2;
      }
      String baseSortie = args[2].endsWith("/") ? args[2].substring(0, args[2].length() - 1) : args[2];
      boolean okOwid = executerSousJob(conf, "owid", "GhgClimateCleanJob-OWID",
          OwidCleanMapper.class, args[0], baseSortie + "/owid_clean");
      if (!okOwid) {
        return 1;
      }
      boolean okFao = executerSousJob(conf, "fao", "GhgClimateCleanJob-FAOSTAT",
          FaoCleanMapper.class, args[1], baseSortie + "/fao_clean");
      return okFao ? 0 : 1;
    } else {
      System.err.println("Mode inconnu pour ghg.clean.mode : " + mode + " (attendu : both, owid, fao)");
      return 2;
    }
  }

  private static void afficherUsage() {
    System.err.println("Usage :");
    System.err.println("  hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob "
        + "[-D mapred.reduce.tasks=N] [-D ghg.clean.combiner=true] "
        + "<owid.csv> <faostat.csv> <output_base>");
    System.err.println("  hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob "
        + "-D ghg.clean.mode=owid <owid.csv> <owid_clean_dir>");
    System.err.println("  hadoop jar tp-bigdata.jar bigdata.clean.GhgClimateCleanJob "
        + "-D ghg.clean.mode=fao <faostat.csv> <fao_clean_dir>");
    ToolRunner.printGenericCommandUsage(System.err);
  }

  public static void main(String[] arguments) throws Exception {
    System.exit(ToolRunner.run(new GhgClimateCleanJob(), arguments));
  }
}
