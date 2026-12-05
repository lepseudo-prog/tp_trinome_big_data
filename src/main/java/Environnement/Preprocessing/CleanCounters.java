
package Environnement.preprocessing;

public class CleanCounters {

    // Nombre total de lignes lues
    public enum Counters {

        TOTAL_ROWS,

        // Nombre de lignes conservees
        VALID_ROWS,

        // Nombre de doublons detectes
        DUPLICATES,

        // Nombre de lignes contenant des valeurs manquantes
        MISSING_VALUES,

        // Nombre de lignes invalides
        INVALID_ROWS,

        // Nombre de valeurs aberrantes
        OUTLIERS
    }
}
