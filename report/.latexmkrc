$pdf_mode = 1;
@default_files = ('main.tex');
$out_dir = 'build';
$aux_dir = 'build';
$pvc_view_file_via_temporary = 0;
$sleep_time = 2;
set_tex_cmds('-interaction=nonstopmode -halt-on-error -file-line-error -synctex=1 %O %S');
