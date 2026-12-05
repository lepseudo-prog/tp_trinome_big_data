package Environnement;

import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;

import org.apache.commons.csv.*;




/*Détecter automatiquement le type de fichier à partir de son nom ;
* Traiter les trois sources séparément ;
* Utiliser les noms des colonnes plutôt que leur position ;
* Conserver les colonnes originales ;
* Supprimer les observations incomplètes ou invalides selon les règles définies ;
* Détecter les doublons selon les caractéristiques des observations ;
* Produire un bilan pour chaque fichier.
*/

public class DataPreprocessing {

    // Types de fichiers pris en charge
    enum Source {EPA, OWID, FAOSTAT}

    // Compteurs statistiques du preprocessing
    static class Statistics {
        int total = 0;
        int valid = 0;
        int rejected = 0;
        int duplicates = 0;
        int missingValues = 0;
    }

    public static void main(String[] args) {

        // Vérification des arguments
        if (args.length != 2) {
            System.out.println("Utilisation : java DataPreprocessing <dossier_entree> <dossier_sortie>");
            return;
        }

        Path inputDir = Paths.get(args[0]);
        Path outputDir = Paths.get(args[1]);

        // Vérification du dossier contenant les CSV
        if (!Files.isDirectory(inputDir)) {
            System.err.println("Dossier d'entree introuvable.");
            return;
        }

        try {
            // Création du dossier de sortie
            Files.createDirectories(outputDir);

            // Parcours des fichiers CSV
            try (DirectoryStream<Path> files = Files.newDirectoryStream(inputDir, "*.csv")) {

                for (Path inputFile : files) {

                    String fileName = inputFile.getFileName().toString().toLowerCase(Locale.ROOT);

                    // Identification de la source
                    Source source;

                    if (fileName.startsWith("epa")) {
                        source = Source.EPA;
                    } else if (fileName.startsWith("owid")) {
                        source = Source.OWID;
                    } else if (fileName.startsWith("faostat")) {
                        source = Source.FAOSTAT;
                    } else {
                        System.out.println("Fichier ignore : " + fileName);
                        continue;
                    }

                    // Construction du nom du fichier nettoyé
                    String outputName = fileName.replaceFirst("(?i)\\.csv$", "_clean.csv");

                    Path outputFile = outputDir.resolve(outputName);

                    // Lancement du preprocessing adapté à la source
                    processFile(inputFile, outputFile, source);
                }
            }

        } catch (IOException e) {
            System.err.println("Erreur : " + e.getMessage());
        }
    }

    // Méthode principale de traitement d'un fichier. Le traitement dépend de la source environnementale.
    public static void processFile(Path inputFile, Path outputFile, Source source) {

        Statistics stats = new Statistics();

        // Ensemble permettant de mémoriser les observations déja traitées
        Set<String> seen = new HashSet<>();

        try (
            Reader reader = Files.newBufferedReader(inputFile);

            BufferedWriter writer = Files.newBufferedWriter(outputFile);

            CSVParser parser = CSVFormat.DEFAULT.builder()
                .setHeader()
                .setSkipHeaderRecord(true)
                .setIgnoreEmptyLines(true)
                .setTrim(true)
                .get()
                .parse(reader);

            CSVPrinter printer = new CSVPrinter(
                writer,
                CSVFormat.DEFAULT
                    .builder()
                    .setHeader(parser.getHeaderMap().keySet()
                        .toArray(new String[0]))
                    .get()
            )
        ) {

            // Récupération des noms de colonnes
            Map<String, Integer> headers = parser.getHeaderMap();

            // Vérification de la structure selon la source
            if (!checkHeaders(headers, source)) {
                System.err.println("Colonnes obligatoires manquantes dans : " + inputFile);
                return;
            }

            // Parcours de toutes les observations
            for (CSVRecord record : parser) {

                stats.total++;

                // Vérification du nombre de champs
                if (!record.isConsistent()) {
                    stats.rejected++;
                    continue;
                }

                // Vérification des champs obligatoires
                if (!hasRequiredValues(record, headers, source)) {
                    stats.rejected++;
                    continue;
                }

                // Vérification des valeurs numeriques
                if (!validateNumericValues(record, headers, source, stats)) {
                    stats.rejected++;
                    continue;
                }

                // Vérification des dates ou annees
                if (!validatePeriod(record, headers, source)) {
                    stats.rejected++;
                    continue;
                }

                // Construction de la clé de detection des doublons
                String key = buildKey(record, headers, source);

                if (!seen.add(key)) {
                    stats.duplicates++;
                    continue;
                }

                // Conservation de toutes les colonnes originales
                printer.printRecord(record);

                stats.valid++;
            }

        } catch (IOException e) {
            System.err.println("Erreur de lecture de " + inputFile + " : " + e.getMessage());
            return;
        }

        // Affichage du bilan
        System.out.println("\n===== " + source + " =====");
        System.out.println("Fichier : " + inputFile.getFileName());
        System.out.println("Total : " + stats.total);
        System.out.println("Valides : " + stats.valid);
        System.out.println("Rejetees : " + stats.rejected);
        System.out.println("Doublons : " + stats.duplicates);
        System.out.println("Valeurs manquantes : " + stats.missingValues);
        System.out.println("Sortie : " + outputFile);
    }

    // Vérification de la présence des colonnes indispensables. Les noms sont comparés sans tenir compte des majuscules.
    static boolean checkHeaders(Map<String, Integer> headers, Source source) {

        switch (source) {

            case EPA:
                return hasColumn(headers, "Date Local")
                    && hasColumn(headers, "State Name")
                    && hasColumn(headers, "Sample Measurement")
                    && hasColumn(headers, "Parameter Name");

            case OWID:
                return hasColumn(headers, "iso_code")
                    && hasColumn(headers, "country")
                    && hasColumn(headers, "year");

            case FAOSTAT:
                return hasColumn(headers, "Area")
                    && hasColumn(headers, "Year")
                    && hasColumn(headers, "Value");

            default:
                return false;
        }
    }

    // Recherche d'une colonne sans tenir compte de la casse
    static boolean hasColumn(Map<String, Integer> headers, String name) {
        return headers.keySet().stream().anyMatch(h -> h.trim().equalsIgnoreCase(name));
    }

    // Récupération d'une valeur en utilisant le nom de la colonne. Cela permet de ne pas dependre de l'ordre des colonnes.
    static String getValue(CSVRecord record, Map<String, Integer> headers, String column) {
        for (String header : headers.keySet()) {
            if (header.trim().equalsIgnoreCase(column)) {
                return record.get(header).trim();
            }
        }

        return "";
    }

    // Vérification des champs obligatoires.
    static boolean hasRequiredValues(CSVRecord record, Map<String, Integer> headers, Source source) {

        switch (source) {

            case EPA:
                return !getValue(record, headers, "Date Local").isEmpty()
                    && !getValue(record, headers, "State Name").isEmpty()
                    && !getValue(record, headers, "Sample Measurement").isEmpty()
                    && !getValue(record, headers, "Parameter Name").isEmpty();

            case OWID:
                return !getValue(record, headers, "iso_code").isEmpty()
                    && !getValue(record, headers, "country").isEmpty()
                    && !getValue(record, headers, "year").isEmpty();

            case FAOSTAT:
                return !getValue(record, headers, "Area").isEmpty()
                    && !getValue(record, headers, "Year").isEmpty()
                    && !getValue(record, headers, "Value").isEmpty();

            default:
                return false;
        }
    }

    // Validation des valeurs numériques. Une valeur vide est comptée comme manquante et conservée. Une valeur non numérique ou infinie entraine le rejet.
    static boolean validateNumericValues(CSVRecord record, Map<String, Integer> headers, Source source, Statistics stats) {

        List<String> numericColumns = new ArrayList<>();

        if (source == Source.EPA) {
            numericColumns.add("Sample Measurement");
        }

        if (source == Source.OWID) {
            numericColumns.addAll(Arrays.asList("population", "gdp", "co2", "co2_per_capita", "consumption_co2", "primary_energy_consumption"));
        }

        if (source == Source.FAOSTAT) {
            numericColumns.add("Value");
        }

        for (String column : numericColumns) {

            if (!hasColumn(headers, column)) {
                continue;
            }

            String value = getValue(record, headers, column);

            if (value.isEmpty()) {
                stats.missingValues++;
                continue;
            }

            try {
                double number = Double.parseDouble(value);

                // Refuser NaN et les valeurs infinies
                if (!Double.isFinite(number)) {
                    return false;
                }

                // Les indicateurs physiques concernés ne doivent pas être négatifs.
                // Les variations de température font exception.
                if (source == Source.EPA && number < 0) {
                    return false;
                }

                if (source == Source.OWID && number < 0) {
                    return false;
                }

            } catch (NumberFormatException e) {
                return false;
            }
        }

        return true;
    }

    // Verification des periodes (EPA : date complete / OWID et FAOSTAT : annee)
    static boolean validatePeriod(CSVRecord record, Map<String, Integer> headers, Source source) {

        try {

            if (source == Source.EPA) {

                String date = getValue(record, headers, "Date Local");

                // Le format EPA est normalement yyyy-MM-dd
                LocalDate.parse(date, DateTimeFormatter.ISO_LOCAL_DATE);
            }

            if (source == Source.OWID || source == Source.FAOSTAT) {

                String yearColumn = source == Source.OWID ? "year" : "Year";

                int year = Integer.parseInt(getValue(record, headers, yearColumn));

                if (year < 1750 || year > 2100) {
                    return false;
                }
            }

            return true;

        } catch (DateTimeParseException | NumberFormatException e) {
            return false;
        }
    }

    // Construction de la clé unique pour détecter les doublons. Les dimensions utilisées dépendent de la source.
    static String buildKey(CSVRecord record, Map<String, Integer> headers, Source source) {

        if (source == Source.EPA) {
            return String.join("|",
                getValue(record, headers, "Date Local"),
                getValue(record, headers, "State Name"),
                getValue(record, headers, "County Name"),
                getValue(record, headers, "Site Num"),
                getValue(record, headers, "Parameter Name"),
                getValue(record, headers, "POC")
            );
        }

        if (source == Source.OWID) {
            return String.join("|",
                getValue(record, headers, "iso_code"),
                getValue(record, headers, "year")
            );
        }

        // Cle FAOSTAT : dimensions disponibles de l'observation
        return String.join("|",
            getValue(record, headers, "Area Code (M49)"),
            getValue(record, headers, "Area"),
            getValue(record, headers, "Item Code"),
            getValue(record, headers, "Item"),
            getValue(record, headers, "Months"),
            getValue(record, headers, "Element Code"),
            getValue(record, headers, "Element"),
            getValue(record, headers, "Year"),
            getValue(record, headers, "Unit")
        );
    }
}
