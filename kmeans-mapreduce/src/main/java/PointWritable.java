import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

/** A point (or partial sum of points) transferred between MapReduce tasks. */
public class PointWritable implements Writable {
    private float[] attributes = new float[0];
    private int nPoints = 1;

    public PointWritable() { }

    public PointWritable(String[] values) { set(values); }

    public PointWritable(float[] values) { set(values); }

    public static PointWritable copy(PointWritable point) {
        PointWritable copy = new PointWritable(point.attributes.clone());
        copy.nPoints = point.nPoints;
        return copy;
    }

    public void set(String[] values) {
        this.attributes = new float[values.length];
        for (int i = 0; i < values.length; i++) {
            this.attributes[i] = Float.parseFloat(values[i].trim());
        }
        this.nPoints = 1;
    }

    public void set(float[] values) {
        this.attributes = values.clone();
        this.nPoints = 1;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(attributes.length);
        out.writeInt(nPoints);
        for (float attribute : attributes) out.writeFloat(attribute);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        int dimension = in.readInt();
        nPoints = in.readInt();
        attributes = new float[dimension];
        for (int i = 0; i < dimension; i++) attributes[i] = in.readFloat();
    }

    public void sum(PointWritable other) {
        if (attributes.length != other.attributes.length) {
            throw new IllegalArgumentException("Points have different dimensions");
        }
        for (int i = 0; i < attributes.length; i++) attributes[i] += other.attributes[i];
        nPoints += other.nPoints;
    }

    public double calcDistance(PointWritable other) {
        if (attributes.length != other.attributes.length) {
            throw new IllegalArgumentException("Points have different dimensions");
        }
        double squared = 0.0;
        for (int i = 0; i < attributes.length; i++) {
            double diff = attributes[i] - other.attributes[i];
            squared += diff * diff;
        }
        return Math.sqrt(squared);
    }

    public void calcAverage() {
        if (nPoints <= 0) return;
        for (int i = 0; i < attributes.length; i++) {
            attributes[i] = Math.round((attributes[i] / nPoints) * 100000f) / 100000f;
        }
        nPoints = 1;
    }

    @Override
    public String toString() {
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < attributes.length; i++) {
            if (i > 0) result.append(',');
            result.append(Float.toString(attributes[i]));
        }
        return result.toString();
    }
}
