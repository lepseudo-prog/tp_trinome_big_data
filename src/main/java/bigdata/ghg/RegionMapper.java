package bigdata.ghg;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Table de correspondance ISO-3 -> grande region geographique pour les 223 pays/territoires
 * presents dans le jeu de donnees OWID CO2.
 *
 * <p>Permet de realiser des agregations regionales sans double comptage directement depuis
 * {@code owid_clean/} (qui ne contient que les entites dotees d'un code ISO-3).
 */
public final class RegionMapper {

  private static final Map<String, String> ISO_VERS_REGION;

  static {
    Map<String, String> m = new HashMap<>();

    // Afrique
    String[] afrique = {
        "AGO", "BDI", "BEN", "BFA", "BWA", "CAF", "CIV", "CMR", "COD", "COG",
        "COM", "CPV", "DJI", "DZA", "EGY", "ERI", "ETH", "GAB", "GHA", "GIN",
        "GMB", "GNB", "GNQ", "KEN", "LBR", "LBY", "LSO", "MAR", "MDG", "MLI",
        "MOZ", "MRT", "MUS", "MWI", "MYT", "NAM", "NER", "NGA", "REU", "RWA",
        "SDN", "SEN", "SHN", "SLE", "SOM", "SSD", "STP", "SWZ", "SYC", "TCD",
        "TGO", "TUN", "TZA", "UGA", "ZAF", "ZMB", "ZWE"
    };
    for (String iso : afrique) {
      m.put(iso, "Africa");
    }

    // Asie
    String[] asie = {
        "AFG", "ARE", "ARM", "AZE", "BGD", "BHR", "BRN", "BTN", "CHN", "CXR",
        "CYP", "GEO", "HKG", "IDN", "IND", "IRN", "IRQ", "ISR", "JOR", "JPN",
        "KAZ", "KGZ", "KHM", "KOR", "KWT", "LAO", "LBN", "LKA", "MAC", "MDV",
        "MMR", "MNG", "MYS", "NPL", "OMN", "PAK", "PHL", "PRK", "PSE", "QAT",
        "SAU", "SGP", "SYR", "THA", "TJK", "TKM", "TLS", "TUR", "TWN", "UZB",
        "VNM", "YEM"
    };
    for (String iso : asie) {
      m.put(iso, "Asia");
    }

    // Europe
    String[] europe = {
        "ALB", "AND", "AUT", "BEL", "BGR", "BIH", "BLR", "CHE", "CZE", "DEU",
        "DNK", "ESP", "EST", "FIN", "FRA", "FRO", "GBR", "GRC", "HRV", "HUN",
        "IRL", "ISL", "ITA", "LIE", "LTU", "LUX", "LVA", "MCO", "MDA", "MKD",
        "MLT", "MNE", "NLD", "NOR", "POL", "PRT", "ROU", "RUS", "SMR", "SRB",
        "SVK", "SVN", "SWE", "UKR", "VAT"
    };
    for (String iso : europe) {
      m.put(iso, "Europe");
    }

    // Amerique du Nord (incluant Amerique centrale et Caraibes, convention OWID)
    String[] ameriqueNord = {
        "ABW", "AIA", "ATG", "BES", "BHS", "BLZ", "BMU", "BRB", "CAN", "CRI",
        "CUB", "CUW", "DMA", "DOM", "GLP", "GRD", "GRL", "GTM", "HND", "HTI",
        "JAM", "KNA", "LCA", "MEX", "MSR", "MTQ", "NIC", "PAN", "SLV", "SPM",
        "SXM", "TCA", "TTO", "USA", "VCT", "VGB"
    };
    for (String iso : ameriqueNord) {
      m.put(iso, "North America");
    }

    // Amerique du Sud
    String[] ameriqueSud = {
        "ARG", "BOL", "BRA", "CHL", "COL", "ECU", "GUF", "GUY", "PER", "PRY",
        "SUR", "URY", "VEN"
    };
    for (String iso : ameriqueSud) {
      m.put(iso, "South America");
    }

    // Oceanie (et Antarctique regroupe en Other/Antarctica si besoin)
    String[] oceanie = {
        "AUS", "COK", "FJI", "FSM", "KIR", "MHL", "NCL", "NIU", "NRU", "NZL",
        "PLW", "PNG", "PYF", "SLB", "TON", "TUV", "VUT", "WLF", "WSM"
    };
    for (String iso : oceanie) {
      m.put(iso, "Oceania");
    }

    m.put("ATA", "Antarctica");

    ISO_VERS_REGION = Collections.unmodifiableMap(m);
  }

  private RegionMapper() {
  }

  /** Retourne la region geographique associee au code ISO-3 (ou "Other" si inconnu). */
  public static String regionPourIso(String isoCode) {
    if (isoCode == null) {
      return "Other";
    }
    String region = ISO_VERS_REGION.get(isoCode.trim());
    return region != null ? region : "Other";
  }
}
