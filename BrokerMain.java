/** Shut down Kafka via its JVM shutdown hooks when the Python supervisor exits. */
class BrokerMain {
    public static void main(String[] args) throws Exception {
        var watch = new Thread(() -> {
            try { System.in.read(); }
            catch (java.io.IOException ignored) { }
            System.exit(0);
        });
        watch.setDaemon(true);
        watch.start();
        kafka.Kafka.main(args);
    }
}
