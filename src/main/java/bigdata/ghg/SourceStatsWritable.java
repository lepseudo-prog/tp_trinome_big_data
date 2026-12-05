package bigdata.ghg;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * Structure Writable binaire pour l'agregation associative des emissions par source dans
 * {@link GhgBySourceJob} (permet un Combiner efficace sans serialisation texte intermediaire).
 */
public class SourceStatsWritable implements Writable {

  private double coal;
  private double oil;
  private double gas;
  private double cement;
  private double flaring;
  private double luc;
  private double co2Reported;
  private long count;

  public SourceStatsWritable() {
  }

  public void set(double coal, double oil, double gas, double cement,
      double flaring, double luc, double co2Reported, long count) {
    this.coal = coal;
    this.oil = oil;
    this.gas = gas;
    this.cement = cement;
    this.flaring = flaring;
    this.luc = luc;
    this.co2Reported = co2Reported;
    this.count = count;
  }

  public void reset() {
    this.coal = 0.0;
    this.oil = 0.0;
    this.gas = 0.0;
    this.cement = 0.0;
    this.flaring = 0.0;
    this.luc = 0.0;
    this.co2Reported = 0.0;
    this.count = 0L;
  }

  public void add(SourceStatsWritable other) {
    this.coal += other.coal;
    this.oil += other.oil;
    this.gas += other.gas;
    this.cement += other.cement;
    this.flaring += other.flaring;
    this.luc += other.luc;
    this.co2Reported += other.co2Reported;
    this.count += other.count;
  }

  public double getCoal() {
    return coal;
  }

  public double getOil() {
    return oil;
  }

  public double getGas() {
    return gas;
  }

  public double getCement() {
    return cement;
  }

  public double getFlaring() {
    return flaring;
  }

  public double getLuc() {
    return luc;
  }

  public double getCo2Reported() {
    return co2Reported;
  }

  public long getCount() {
    return count;
  }

  /** Somme des 5 sources fossiles et industrielles (hors usage des sols). */
  public double getFossilSum() {
    return coal + oil + gas + cement + flaring;
  }

  /** Somme des 6 sources incluant le changement d'affectation des sols (LUC). */
  public double getTotalWithLuc() {
    return getFossilSum() + luc;
  }

  /** Identifie la source d'emissions dominante sur la periode. */
  public String getDominantSource() {
    String bestName = "coal";
    double bestVal = coal;
    if (oil > bestVal) {
      bestVal = oil;
      bestName = "oil";
    }
    if (gas > bestVal) {
      bestVal = gas;
      bestName = "gas";
    }
    if (cement > bestVal) {
      bestVal = cement;
      bestName = "cement";
    }
    if (flaring > bestVal) {
      bestVal = flaring;
      bestName = "flaring";
    }
    if (luc > bestVal) {
      bestName = "land_use_change";
    }
    return bestName;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeDouble(coal);
    out.writeDouble(oil);
    out.writeDouble(gas);
    out.writeDouble(cement);
    out.writeDouble(flaring);
    out.writeDouble(luc);
    out.writeDouble(co2Reported);
    out.writeLong(count);
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    this.coal = in.readDouble();
    this.oil = in.readDouble();
    this.gas = in.readDouble();
    this.cement = in.readDouble();
    this.flaring = in.readDouble();
    this.luc = in.readDouble();
    this.co2Reported = in.readDouble();
    this.count = in.readLong();
  }
}
