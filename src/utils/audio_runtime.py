import os


def get_ffmpeg_path() -> str | None:
    try:
        import imageio_ffmpeg
    except ImportError:
        return None

    return imageio_ffmpeg.get_ffmpeg_exe()


def configure_audio_segment() -> None:
    ffmpeg_path = get_ffmpeg_path()
    if not ffmpeg_path:
        return

    ffmpeg_dir = os.path.dirname(ffmpeg_path)
    os.environ["PATH"] = ffmpeg_dir + os.pathsep + os.environ.get("PATH", "")

    from pydub import AudioSegment

    AudioSegment.converter = ffmpeg_path
    AudioSegment.ffmpeg = ffmpeg_path
    AudioSegment.ffprobe = ffmpeg_path
