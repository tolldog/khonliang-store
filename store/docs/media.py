"""Inspect and render raster images and PDFs without trusting their extensions."""

from __future__ import annotations

import math
import os
from io import BytesIO
from pathlib import Path

import pymupdf
from PIL import ExifTags, Image, ImageOps
from PIL.TiffImagePlugin import IFDRational

# Independent of the compressed-byte quota: a small file may decode to a
# very large image. Pillow's own decompression-bomb checks also remain enabled.
_MAX_PIXELS = int(os.environ.get("KHONLIANG_BLOB_MAX_PIXELS", "50000000"))
_HASH_RENDER_PX = 256
_SWAPS_AXES = {5, 6, 7, 8}
# Omit location, opaque vendor payloads, uninterpreted comments and IFD offsets.
_OMIT_EXIF = {ExifTags.IFD.GPSInfo, ExifTags.IFD.Exif, ExifTags.IFD.Interop,
              ExifTags.IFD.MakerNote, 37510}


def sniff_mime(data: bytes) -> str:
    """Return a MIME type from the file signature, or octet-stream if unknown."""
    # Raster payloads can themselves contain a PDF header in a comment.
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith((b"II*\0", b"MM\0*", b"II+\0", b"MM\0+")):
        return "image/tiff"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return "image/webp"
    if data.startswith(b"BM"):
        return "image/bmp"
    if data.startswith(b"\0\0\x01\0"):
        return "image/x-icon"
    if b"%PDF-" in data[:1024]:
        return "application/pdf"
    return "application/octet-stream"


def _path_mime(path: Path) -> str:
    with path.open("rb") as stream:
        return sniff_mime(stream.read(1024))


def _check_pixels(width: int, height: int) -> None:
    if width < 1 or height < 1:
        raise ValueError(f"invalid image dimensions {width}x{height}")
    if width * height > _MAX_PIXELS:
        raise ValueError(f"image dimensions {width}x{height} exceed the pixel limit ({_MAX_PIXELS})")


def _json_exif(value):
    if isinstance(value, (str, int)) or value is None:
        return value
    if isinstance(value, (float, IFDRational)):
        number = float(value)
        return number if math.isfinite(number) else None
    if isinstance(value, (list, tuple)):
        return [_json_exif(item) for item in value]
    # Opaque binary fields can contain thumbnails, vendor data or GPS.
    return None


def _exif(image: Image.Image) -> dict:
    tags = image.getexif()
    fields = dict(tags.get_ifd(ExifTags.IFD.Exif)) if ExifTags.IFD.Exif in tags else {}
    fields.update(tags)
    result = {}
    for tag, value in fields.items():
        if tag in _OMIT_EXIF:
            continue
        name = ExifTags.TAGS.get(tag)
        if name is not None and (safe := _json_exif(value)) is not None:
            result[name] = safe
    return result


def _open_pdf(path: Path) -> pymupdf.Document:
    pdf = pymupdf.open(filename=str(path), filetype="pdf")
    if pdf.needs_pass or not pdf.page_count:
        pdf.close()
        raise ValueError("cannot read encrypted or empty PDF")
    return pdf


def probe(path: Path) -> dict:
    """Return media metadata; image dimensions respect EXIF orientation."""
    mime = _path_mime(path)
    info = {"mime": mime, "size": path.stat().st_size, "page_count": 1,
            "width": None, "height": None, "exif": {}, "pdf_info": {}}
    if mime == "application/pdf":
        with _open_pdf(path) as pdf:
            info.update(page_count=pdf.page_count, pdf_info=pdf.metadata)
    elif mime.startswith("image/"):
        with Image.open(path) as image:
            width, height = image.size
            _check_pixels(width, height)
            exif = _exif(image)
            # TIFF dimensions are already oriented by Pillow.
            if image.format != "TIFF" and exif.get("Orientation") in _SWAPS_AXES:
                width, height = height, width
            page_count = image.n_frames if image.format == "TIFF" else 1
            info.update(page_count=page_count, width=width, height=height, exif=exif)
    else:
        raise ValueError("expected a supported raster image or a PDF")
    return info


def _render_image(image: Image.Image, max_px: int, *, preserve_decoder: bool = False) -> Image.Image:
    _check_pixels(*image.size)
    # JPEG can do some of the resizing at decode time. Pillow also applies
    # TIFF orientation itself during decoding.
    image.draft(None, (max_px, max_px))
    image.load()
    orient = (image.format != "TIFF"
              and image.getexif().get(ExifTags.Base.Orientation, 1) != 1)
    raster = image
    if image.mode.startswith("I;16") or image.mode == "I":
        # Plain RGB/L conversion clips 16-bit samples above 255 to white.
        # Pillow can resize in floating point without the integer clipping.
        raster = image.convert("F")
    elif image.mode == "P":
        # Palette images only support nearest-neighbour resizing.
        raster = image.convert("RGBA" if "transparency" in image.info else "RGB")
    if preserve_decoder and raster is image:
        if max(raster.size) > max_px:
            # Resize into a new image rather than mutating a TIFF decoder
            # that will be used to seek to the next frame.
            width, height = raster.size
            scale = max_px / max(width, height)
            size = (max(1, round(width * scale)), max(1, round(height * scale)))
            raster = raster.resize(size, Image.Resampling.LANCZOS, reducing_gap=2)
    else:
        raster.thumbnail((max_px, max_px), Image.Resampling.LANCZOS)
    if raster.mode == "F" and image.mode != "F":
        signed = image.format == "TIFF" and image.tag_v2.get(339) == (2,)
        offset = 32768 if signed else 0
        raster = raster.point(lambda value: value * (255 / 65535) + offset * (255 / 65535)).convert("L")
    if orient:
        ImageOps.exif_transpose(raster, in_place=True)
    if "A" in raster.getbands() or "transparency" in raster.info:
        rgba = raster.convert("RGBA")
        rgb = Image.new("RGB", rgba.size, "white")
        rgb.paste(rgba, mask=rgba.getchannel("A"))
        return rgb
    return raster.convert("RGB") if raster.mode not in {"RGB", "L"} else raster


def _render_pdf(pdf: pymupdf.Document, page: int, max_px: int) -> Image.Image:
    if page > pdf.page_count:
        raise ValueError(f"page {page} is out of range")
    pdf_page = pdf[page - 1]
    rect = pdf_page.rect
    longest = max(rect.width, rect.height)
    if not math.isfinite(longest) or min(rect.width, rect.height) <= 0:
        raise ValueError("PDF page has invalid dimensions")
    scale = max_px / longest
    matrix = pymupdf.Matrix(scale, scale)
    bounds = (rect * matrix).irect
    _check_pixels(bounds.width, bounds.height)
    pixmap = pdf_page.get_pixmap(matrix=matrix, colorspace=pymupdf.csRGB, alpha=False)
    image = Image.frombytes("RGB", (pixmap.width, pixmap.height), pixmap.samples)
    image.thumbnail((max_px, max_px), Image.Resampling.LANCZOS)
    return image


def render_page(path: Path, page: int, max_px: int) -> bytes:
    """Render a one-based page as JPEG, with neither dimension over max_px."""
    if page < 1 or max_px < 1:
        raise ValueError("page and max_px must be positive")
    if _path_mime(path) == "application/pdf":
        with _open_pdf(path) as pdf:
            raster = _render_pdf(pdf, page, max_px)
    else:
        # Opening via a stream disables Pillow's filename-based mmap
        # shortcut, which maps raw TIFF data using its already-oriented
        # dimensions before the TIFF decoder applies EXIF orientation.
        with path.open("rb") as stream, Image.open(stream) as image:
            if page > 1 and image.format != "TIFF":
                raise ValueError(f"page {page} is out of range")
            try:
                image.seek(page - 1)
            except EOFError as exc:
                raise ValueError(f"page {page} is out of range") from exc
            return _jpeg(_render_image(image, max_px))
    return _jpeg(raster)


def _jpeg(raster: Image.Image) -> bytes:
    output = BytesIO()
    raster.save(output, format="JPEG", quality=85)
    return output.getvalue()


def _dhash(raster: Image.Image) -> str:
    pixels = list(raster.convert("L").resize((9, 8), Image.Resampling.LANCZOS).getdata())
    value = 0
    for row in range(0, 72, 9):
        for i in range(row, row + 8):
            value = (value << 1) | (pixels[i] > pixels[i + 1])
    return f"{value:016x}"


def page_dhashes(path: Path, max_pages: int = 500) -> list[str]:
    """Return at most max_pages 64-bit dHashes, in source page order."""
    if max_pages < 1:
        return []
    if _path_mime(path) == "application/pdf":
        with _open_pdf(path) as pdf:
            return [_dhash(_render_pdf(pdf, page, _HASH_RENDER_PX))
                    for page in range(1, min(pdf.page_count, max_pages) + 1)]
    # Like render_page, keep raw TIFF frames off Pillow's mmap path.
    with path.open("rb") as stream, Image.open(stream) as image:
        if image.format != "TIFF":
            return [_dhash(_render_image(image, _HASH_RENDER_PX))]
        # Walk sequentially instead of reading n_frames, which scans the
        # entire directory chain of a TIFF even when max_pages is small.
        hashes = []
        for index in range(max_pages):
            try:
                image.seek(index)
            except EOFError:
                break
            hashes.append(_dhash(_render_image(image, _HASH_RENDER_PX, preserve_decoder=True)))
        return hashes


def hamming(a: str, b: str) -> int:
    """Return the number of different bits in two hexadecimal dHashes."""
    return (int(a, 16) ^ int(b, 16)).bit_count()
