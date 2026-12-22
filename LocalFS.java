import java.io.*;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;

/** Single-user Windows file source and checkpoints, with NTFS-inherited access. */
public class LocalFS extends RawLocalFileSystem {
    @Override public FileStatus getFileStatus(Path path) throws IOException {
        File f = pathToFile(path);
        if (!f.exists()) throw new FileNotFoundException(path.toString());
        return new FileStatus(f.length(), f.isDirectory(), 1, getDefaultBlockSize(path),
                              f.lastModified(), makeQualified(path));
    }

    @Override public FileStatus[] listStatus(Path path) throws IOException {
        FileStatus status = getFileStatus(path);
        if (!status.isDirectory()) return new FileStatus[]{status};
        File[] entries = pathToFile(path).listFiles();
        if (entries == null) throw new IOException("Cannot list " + path);
        java.util.List<FileStatus> files = new java.util.ArrayList<>();
        for (File entry : entries) {
            try { files.add(getFileStatus(new Path(path, entry.getName()))); }
            catch (FileNotFoundException gone) { /* concurrent rename */ }
        }
        return files.toArray(new FileStatus[0]);
    }

    @Override protected boolean mkOneDirWithMode(Path path, File dir, FsPermission mode) {
        return dir.mkdir();
    }

    @Override protected OutputStream createOutputStreamWithMode(Path path, boolean append,
                                                               FsPermission mode) throws IOException {
        return Files.newOutputStream(pathToFile(path).toPath(), StandardOpenOption.CREATE,
                append ? StandardOpenOption.APPEND : StandardOpenOption.TRUNCATE_EXISTING);
    }
}
