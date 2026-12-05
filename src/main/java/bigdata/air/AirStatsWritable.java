
package bigdata.air;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

public class AirStatsWritable implements Writable {

    public long count;
    public double sumMean;
    public double maxValue;

    public long sumAqi;
    public int maxAqi;

    public long above100;
    public long above150;

    public double sumLat;
    public double sumLon;

    // Constructeur obligatoire pour Hadoop
    public AirStatsWritable() {
        count = 0;
        maxValue = Double.NEGATIVE_INFINITY;
        maxAqi = Integer.MIN_VALUE;
    }

    // Construction depuis une observation EPA
    public AirStatsWritable(
            double mean,
            double max,
            int aqi,
            double lat,
            double lon) {

        count = 1;

        sumMean = mean;
        maxValue = max;

        sumAqi = aqi;
        maxAqi = aqi;

        above100 = aqi > 100 ? 1 : 0;
        above150 = aqi > 150 ? 1 : 0;

        sumLat = lat;
        sumLon = lon;
    }

    // Fusion de deux ensembles de statistiques
    public void merge(AirStatsWritable other) {

        count += other.count;

        sumMean += other.sumMean;
        maxValue = Math.max(maxValue, other.maxValue);

        sumAqi += other.sumAqi;
        maxAqi = Math.max(maxAqi, other.maxAqi);

        above100 += other.above100;
        above150 += other.above150;

        sumLat += other.sumLat;
        sumLon += other.sumLon;
    }

    // Serialisation Hadoop
    @Override
    public void write(DataOutput out) throws IOException {

        out.writeLong(count);

        out.writeDouble(sumMean);
        out.writeDouble(maxValue);

        out.writeLong(sumAqi);
        out.writeInt(maxAqi);

        out.writeLong(above100);
        out.writeLong(above150);

        out.writeDouble(sumLat);
        out.writeDouble(sumLon);
    }

    // Deserialisation Hadoop
    @Override
    public void readFields(DataInput in) throws IOException {

        count = in.readLong();

        sumMean = in.readDouble();
        maxValue = in.readDouble();

        sumAqi = in.readLong();
        maxAqi = in.readInt();

        above100 = in.readLong();
        above150 = in.readLong();

        sumLat = in.readDouble();
        sumLon = in.readDouble();
    }

    // Statistiques finales
    public double getMean() {
        return count == 0 ? 0 : sumMean / count;
    }

    public double getMeanAqi() {
        return count == 0 ? 0 : (double) sumAqi / count;
    }

    public double getMeanLat() {
        return count == 0 ? 0 : sumLat / count;
    }

    public double getMeanLon() {
        return count == 0 ? 0 : sumLon / count;
    }
}
