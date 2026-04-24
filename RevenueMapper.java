import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import java.io.IOException;

public class RevenueMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString();
        if (line.startsWith("userId")) return;
        String[] parts = line.split(",");
        if (parts.length < 6) return;
        String category = parts[3].trim();
        String action   = parts[4].trim();
        double price    = Double.parseDouble(parts[5].trim());
        if (action.equals("PURCHASE")) {
            context.write(new Text(category), new DoubleWritable(price));
        }
    }
}
