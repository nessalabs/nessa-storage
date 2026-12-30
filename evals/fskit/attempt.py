"""Blender subprocess stages for the isolated managed export."""

import hashlib
import os
from pathlib import Path
import sys
import time

import bpy


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def interrupted(scene, source, work):
    render = scene.render
    render.resolution_x = 640
    render.resolution_y = 360
    render.resolution_percentage = 100
    render.fps = 24
    render.fps_base = 1.0
    render.use_sequencer = True
    scene.view_settings.view_transform = 'Standard'
    strip = scene.sequence_editor_create().strips.new_movie('Nessa', str(source), 1, 1)
    strip.use_proxy = False
    scene.frame_set(1)
    require(bpy.ops.render.render(write_still=False) == {'FINISHED'}, 'warm render failed')

    source_duration = strip.frame_duration
    require(source_duration >= 1176, 'movie is too short for the cut')
    strip.frame_offset_start = 1152
    strip.frame_offset_end = source_duration - 1176
    scene.frame_start = 1153
    scene.frame_end = 1176
    scene.frame_set(1153)
    render.image_settings.media_type = 'VIDEO'
    render.image_settings.file_format = 'FFMPEG'
    render.ffmpeg.format = 'MPEG4'
    render.ffmpeg.codec = 'H264'
    render.filepath = str(work / 'staged.mp4')

    project = work / 'cut.blend'
    saved = bpy.ops.wm.save_as_mainfile(filepath=str(project), relative_remap=False)
    require(saved == {'FINISHED'}, 'saving the project failed')
    project.chmod(0o400)
    stat = project.stat()
    revision = hashlib.sha256(project.read_bytes()).hexdigest()
    print(f'GUARD project {stat.st_dev} {stat.st_ino} {revision}', flush=True)

    render.image_settings.media_type = 'IMAGE'
    render.image_settings.file_format = 'PNG'
    render.filepath = str(work / 'interrupted.rejected.png')
    time.sleep(2)
    cursor = (work.parent / 'meter.log').stat().st_size
    os.link(work / '.outage-owner', work.parent / 'offline')
    print(f'GUARD fault-target 1153 {cursor}', flush=True)
    scene.frame_set(1153)
    try:
        result = bpy.ops.render.render(write_still=True)
    except RuntimeError as error:
        print(f'GUARD fault-operator-error {error}', flush=True)
        result = {'CANCELLED'}
    require(result in ({'FINISHED'}, {'CANCELLED'}), 'unexpected fault render status')
    print(f'GUARD fault-complete {next(iter(result))}', flush=True)


def reopened(scene, source, work):
    require(Path(bpy.data.filepath) == work / 'cut.blend', 'wrong reopened project')
    editor = scene.sequence_editor
    strip = editor.strips.get('Nessa') if editor is not None else None
    require(
        strip is not None and Path(strip.filepath) == source and not strip.use_proxy,
        'wrong movie in the reopened project',
    )
    render = scene.render
    require(
        scene.frame_start == 1153 and scene.frame_end == 1176
        and render.resolution_x == 640 and render.resolution_y == 360
        and render.resolution_percentage == 100
        and render.fps == 24 and render.fps_base == 1.0 and render.use_sequencer
        and render.image_settings.file_format == 'FFMPEG'
        and render.ffmpeg.format == 'MPEG4' and render.ffmpeg.codec == 'H264'
        and Path(render.filepath) == work / 'staged.mp4',
        'wrong reopened export settings',
    )
    require(bpy.ops.render.render(animation=True) == {'FINISHED'}, 'export render failed')
    print('GUARD export-complete', flush=True)


source = Path(sys.argv[-2])
mode = sys.argv[-1]
work = Path.cwd()
require(source.name == 'stream.mp4' and source.parent.is_mount(), 'wrong movie mount')
scene = bpy.context.scene
if mode == 'interrupted':
    interrupted(scene, source, work)
elif mode == 'reopened':
    reopened(scene, source, work)
else:
    raise RuntimeError(f'unknown guard stage {mode}')
