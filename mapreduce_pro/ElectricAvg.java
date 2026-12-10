import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Trung binh kWh moi thang cua tung ho + ho co trung binh cao nhat.
 *
 * Input    : household_details.csv, reading_details.csv (cung nam trong 1 thu muc input)
 * Splitting: Hadoop tu tach moi file thanh tung dong
 * Mapping  : moi dong -> <MeterID, "O:Owner"> hoac <MeterID, "R:kWh">
 * Shuffle  : Hadoop tu gom cac cap cung MeterID (H01, H02, ...)
 * Reducing : ghep ten + tinh trung binh -> <MeterID, Owner, Avg>; cleanup() in dong MAX
 */
public class ElectricAvg {

    // ---------- MAPPING ----------
    public static class ElectricMapper extends Mapper<Object, Text, Text, Text> {
        private boolean isHousehold;
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void setup(Context context) {
            // Phan biet 2 file bang ten file cua split dang xu ly
            String fileName = ((FileSplit) context.getInputSplit()).getPath().getName();
            isHousehold = fileName.toLowerCase().contains("household");
        }

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] f = line.split(",");
            for (int i = 0; i < f.length; i++) f[i] = f[i].trim();

            if (isHousehold) {
                // MeterID, Owner, Ward
                if (f.length < 3 || f[0].equalsIgnoreCase("MeterID")) return; // bo header
                outKey.set(f[0]);
                outVal.set("O:" + f[1]);                 // <H01, O:Nguyen>
                context.write(outKey, outVal);
            } else {
                // ReadingID, MeterID, Month, kWh
                if (f.length < 4 || f[0].equalsIgnoreCase("ReadingID")) return; // bo header
                outKey.set(f[1]);
                outVal.set("R:" + f[3]);                 // <H01, R:328>
                context.write(outKey, outVal);
            }
        }
    }

    // ---------- REDUCING ----------
    public static class ElectricReducer extends Reducer<Text, Text, Text, Text> {
        private double maxAvg = -1;
        private final List<String> maxRows = new ArrayList<>();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String owner = "";
            double sum = 0;
            int count = 0;

            for (Text v : values) {
                String s = v.toString();
                if (s.startsWith("O:")) {
                    owner = s.substring(2);
                } else if (s.startsWith("R:")) {
                    sum += Double.parseDouble(s.substring(2));
                    count++;                              // dem so thang thuc te
                }
            }
            if (count == 0) return;                       // ho khong co chi so dien

            double avg = sum / count;
            String avgStr = String.format(Locale.US, "%.1f", avg);

            // <H01, Nguyen, 317.3>
            context.write(key, new Text(owner + "\t" + avgStr));

            // Theo doi ho cao nhat (xu ly truong hop hoa nhau)
            String row = key.toString() + "\t" + owner + "\t" + avgStr;
            if (avg > maxAvg + 1e-9) {
                maxAvg = avg;
                maxRows.clear();
                maxRows.add(row);
            } else if (Math.abs(avg - maxAvg) <= 1e-9) {
                maxRows.add(row);
            }
        }

        // Chay 1 lan sau khi reduce xong tat ca key -> in dong Max
        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (String row : maxRows) {
                context.write(new Text("MAX"), new Text(row));
            }
        }
    }

    // ---------- DRIVER ----------
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: ElectricAvg <input dir> <output dir>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "electric average");
        job.setJarByClass(ElectricAvg.class);

        job.setMapperClass(ElectricMapper.class);
        job.setReducerClass(ElectricReducer.class);
        job.setNumReduceTasks(1);          // can 1 reducer de dong MAX la max cua tat ca ho

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
